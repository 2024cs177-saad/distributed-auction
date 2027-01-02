"""Phase 1 wire, Python, configuration and connectivity contract checks."""

from collections.abc import Sequence
from concurrent.futures import ThreadPoolExecutor
from importlib import import_module
from inspect import Parameter, signature
import json
from pathlib import Path
import shutil
import subprocess
import sys
from typing import get_args, get_origin, get_type_hints

import grpc
import pytest

from proto import auction_pb2 as auction
from proto import auction_pb2_grpc as auction_grpc
from proto import cluster_pb2 as cluster
from proto import cluster_pb2_grpc as cluster_grpc
from src import contracts
from src.replication import SQLiteReplication

ROOT = Path(__file__).resolve().parents[2]
ALICE_UUID = "3bb96a2e-7f74-4d00-9d5e-d783500016b7"
BOB_UUID = "a82f91bc-87e6-4b86-9244-d2d2eab00948"


def test_clean_generation_is_repeatable_and_cwd_independent(tmp_path: Path) -> None:
    # Use a fresh root with spaces and no generated code, and run from outside it.
    root = tmp_path / "clean checkout"
    inputs = [
        "scripts/generate_proto.py",
        "proto/__init__.py",
        "proto/auction.proto",
        "proto/cluster.proto",
        "src/__init__.py",
        "src/contracts.py",
    ]
    for name in inputs:
        target = root / name
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(ROOT / name, target)

    generator = [sys.executable, str(root / "scripts" / "generate_proto.py")]
    modules = ["auction_pb2", "auction_pb2_grpc", "cluster_pb2", "cluster_pb2_grpc"]
    subprocess.run(generator, cwd=tmp_path, check=True, timeout=30)
    generated = {name: (root / "proto" / f"{name}.py").read_bytes() for name in modules}
    subprocess.run(generator, cwd=tmp_path, check=True, timeout=30)
    assert generated == {
        name: (root / "proto" / f"{name}.py").read_bytes() for name in modules
    }
    subprocess.run(
        [sys.executable, "-c", "from src import contracts; "
         "from proto import auction_pb2_grpc, cluster_pb2_grpc"],
        cwd=root,
        check=True,
        timeout=30,
    )


def test_python_contracts_and_module_imports() -> None:
    assert contracts.Mutation == auction.CreateRequest | auction.BidRequest | auction.CloseRequest
    protocols = (
        contracts.LogicalClock, contracts.FailureMonitor, contracts.Consensus,
        contracts.HardStateStore, contracts.Replication, contracts.AuctionTransaction,
        contracts.StateMachine, contracts.PeerTransport,
    )
    for protocol in protocols:
        for name, method in vars(protocol).items():
            if not name.startswith("_"):
                assert "return" in get_type_hints(method), f"{protocol.__name__}.{name}"
    for package in ("src", "client"):
        for module in sorted((ROOT / package).glob("*.py")):
            if module.stem != "__init__":
                import_module(f"{package}.{module.stem}")


def _annotation_shape(annotation: object) -> tuple:
    """Treat typing aliases and their collections.abc equivalents alike."""
    return get_origin(annotation) or annotation, tuple(map(_annotation_shape, get_args(annotation)))


def test_replication_protocol_signatures_match_sqlite() -> None:
    merge_parameters = (("prev_index", int), ("prev_term", int), ("entries", Sequence[cluster.LogEntry]))
    none_type = type(None)
    expected = {
        "progress": ((), contracts.LogProgress),
        "validated_progress": ((), contracts.LogProgress),
        "term_at": ((("index", int),), int | None),
        "entries_from": ((("index", int), ("limit", int)), tuple[cluster.LogEntry, ...]),
        "append_local": ((("entry", cluster.LogEntry),), none_type),
        "matches_prefix": ((("index", int), ("term", int)), bool),
        "merge_entries": (merge_parameters, contracts.MergeResult),
        "reconcile_follower": (merge_parameters + (("leader_commit", int),), contracts.MergeResult),
        "advance_commit": ((("through_index", int),), none_type),
        "apply_committed": ((("through_index", int),), none_type),
        "result_at": ((("index", int),), auction.ClientResult | None),
        "auction_snapshot": ((("auction_id", str),), contracts.AuctionSnapshot),
        "recorded_request": ((("request_id", str),), contracts.RecordedRequest | None),
    }
    assert {name for name in vars(contracts.Replication) if not name.startswith("_")} == expected.keys()

    for implementation in (contracts.Replication, SQLiteReplication):
        for name, (arguments, return_type) in expected.items():
            method = getattr(implementation, name)
            parameters = signature(method).parameters
            label = f"{implementation.__name__}.{name}"
            assert tuple(parameters) == ("self", *(argument for argument, _ in arguments)), label
            assert parameters["self"].kind == Parameter.POSITIONAL_OR_KEYWORD, label
            assert all(parameter.default is Parameter.empty for parameter in parameters.values()), label
            hints = get_type_hints(method)
            for argument, annotation in arguments:
                kind = Parameter.KEYWORD_ONLY if argument == "limit" else Parameter.POSITIONAL_OR_KEYWORD
                assert parameters[argument].kind == kind, label
                assert _annotation_shape(hints[argument]) == _annotation_shape(annotation), label
            assert _annotation_shape(hints["return"]) == _annotation_shape(return_type), label


@pytest.mark.parametrize(
    ("descriptor", "service_name", "qualified_name", "methods"),
    [
        (
            auction.DESCRIPTOR, "AuctionService", "auction.v1.AuctionService",
            {
                "CreateAuction": (auction.CreateRequest, auction.ClientResult),
                "PlaceBid": (auction.BidRequest, auction.ClientResult),
                "GetAuction": (auction.AuctionQuery, auction.ClientResult),
                "CloseAuction": (auction.CloseRequest, auction.ClientResult),
                "GetWinner": (auction.AuctionQuery, auction.ClientResult),
                "GetNodeStatus": (auction.StatusQuery, auction.NodeStatus),
            },
        ),
        (
            cluster.DESCRIPTOR, "ClusterService", "auction.cluster.v1.ClusterService",
            {
                "RequestVote": (cluster.RequestVoteRequest, cluster.RequestVoteResponse),
                "AppendEntries": (cluster.AppendEntriesRequest, cluster.AppendEntriesResponse),
            },
        ),
    ],
)
def test_rpc_names_and_unary_type_mappings(descriptor, service_name, qualified_name, methods) -> None:
    service = descriptor.services_by_name[service_name]
    assert service.full_name == qualified_name
    assert set(service.methods_by_name) == methods.keys()
    for name, (request, response) in methods.items():
        method = service.methods_by_name[name]
        assert method.input_type is request.DESCRIPTOR
        assert method.output_type is response.DESCRIPTOR
        assert not method.client_streaming
        assert not method.server_streaming


@pytest.mark.parametrize(
    "command",
    [
        auction.CreateRequest(
            request_id="r1", auction_id="A001", item_name="Laptop", starting_price_lkr=50_000
        ),
        auction.BidRequest(
            request_id="r2", auction_id="A001", bidder_id=ALICE_UUID,
            amount_lkr=55_000, bidder_name="Alice",
        ),
        auction.CloseRequest(request_id="r4", auction_id="A001"),
    ],
)
def test_mutation_round_trip(command) -> None:
    assert type(command).FromString(command.SerializeToString()) == command


@pytest.mark.parametrize(
    ("message", "name", "number"),
    [
        (auction.BidRequest, "bidder_name", 5),
        (auction.Auction, "highest_bidder_name", 7),
    ],
)
def test_bidder_name_fields_are_optional_strings(message, name: str, number: int) -> None:
    field = message.DESCRIPTOR.fields_by_name[name]
    assert field.number == number
    assert field.type == field.TYPE_STRING
    assert field.has_presence
    assert not message().HasField(name)
    assert message(**{name: ""}).HasField(name)  # Presence does not imply valid input.


def test_same_display_name_preserves_distinct_bidder_ids() -> None:
    first = auction.BidRequest(
        request_id="r2", auction_id="A001", bidder_id=ALICE_UUID,
        amount_lkr=55_000, bidder_name="Bob",
    )
    second = auction.BidRequest(
        request_id="r3", auction_id="A001", bidder_id=BOB_UUID,
        amount_lkr=60_000, bidder_name="Bob",
    )
    decoded_first = auction.BidRequest.FromString(first.SerializeToString())
    decoded_second = auction.BidRequest.FromString(second.SerializeToString())
    assert decoded_first.bidder_name == decoded_second.bidder_name == "Bob"
    assert (decoded_first.bidder_id, decoded_second.bidder_id) == (ALICE_UUID, BOB_UUID)


def test_command_oneof_presence_and_replacement() -> None:
    entry = cluster.LogEntry(log_index=1, term=1, logical_clock=3)
    assert entry.WhichOneof("command") is None
    assert {field.name for field in entry.DESCRIPTOR.oneofs_by_name["command"].fields} == {
        "create", "bid", "close", "no_op"
    }
    entry.create.CopyFrom(auction.CreateRequest(request_id="r1"))
    assert entry.WhichOneof("command") == "create"
    entry.bid.CopyFrom(auction.BidRequest(request_id="r2"))
    assert entry.WhichOneof("command") == "bid"
    assert not entry.HasField("create")
    entry.close.CopyFrom(auction.CloseRequest(request_id="r4"))
    assert entry.WhichOneof("command") == "close"
    assert not entry.HasField("bid")


def test_no_op_entry() -> None:
    barrier = cluster.LogEntry(log_index=1, term=1, logical_clock=3, no_op=cluster.NoOp())
    copy = cluster.LogEntry.FromString(barrier.SerializeToString())
    assert copy.WhichOneof("command") == "no_op"
    assert list(copy.no_op.ListFields()) == []


def test_empty_heartbeat_and_match_index_presence() -> None:
    heartbeat = cluster.AppendEntriesRequest(term=1, leader_id="n1", logical_clock=1)
    assert not heartbeat.entries
    assert (heartbeat.prev_log_index, heartbeat.prev_log_term, heartbeat.leader_commit) == (0, 0, 0)
    rejected = cluster.AppendEntriesResponse(term=1, success=False)
    accepted = cluster.AppendEntriesResponse(term=1, success=True, match_index=0)
    assert not rejected.HasField("match_index")
    assert cluster.AppendEntriesResponse.FromString(accepted.SerializeToString()).HasField("match_index")


def test_vote_messages() -> None:
    request = cluster.RequestVoteRequest(
        term=3, candidate_id="n2", last_log_index=8, last_log_term=2, logical_clock=17
    )
    response = cluster.RequestVoteResponse(term=3, vote_granted=True, logical_clock=19)
    assert cluster.RequestVoteRequest.FromString(request.SerializeToString()) == request
    assert cluster.RequestVoteResponse.FromString(response.SerializeToString()) == response


def test_append_entries_batch() -> None:
    batch = [
        cluster.LogEntry(log_index=2, term=2, logical_clock=3, no_op=cluster.NoOp()),
        cluster.LogEntry(
            log_index=3, term=2, logical_clock=6,
            bid=auction.BidRequest(
                request_id="r2", auction_id="A001", bidder_id=ALICE_UUID,
                amount_lkr=55_000, bidder_name="Alice",
            ),
        ),
    ]
    append = cluster.AppendEntriesRequest(
        term=2, leader_id="n2", prev_log_index=1, prev_log_term=1,
        entries=batch, leader_commit=1, logical_clock=9,
    )
    decoded = cluster.AppendEntriesRequest.FromString(append.SerializeToString())
    assert list(decoded.entries) == batch
    assert decoded.entries[0].logical_clock != decoded.logical_clock
    assert decoded.entries[1].WhichOneof("command") == "bid"
    assert decoded.entries[1].bid.bidder_name == "Alice"


def test_auction_and_result_optional_presence() -> None:
    snapshot = auction.Auction(auction_id="A001", status=auction.AUCTION_STATUS_OPEN)
    assert not snapshot.HasField("highest_bid_lkr")
    assert not snapshot.HasField("highest_bidder_id")
    assert not snapshot.HasField("highest_bidder_name")
    snapshot.highest_bid_lkr = 0  # Wire presence is independent of business validity.
    snapshot.highest_bidder_id = ALICE_UUID
    snapshot.highest_bidder_name = "Alice"
    decoded = auction.Auction.FromString(snapshot.SerializeToString())
    assert decoded.HasField("highest_bid_lkr")
    assert decoded.highest_bid_lkr == 0
    assert decoded.HasField("highest_bidder_id")
    assert decoded.HasField("highest_bidder_name")
    assert decoded.highest_bidder_name == "Alice"
    result = auction.ClientResult(code=auction.RESULT_CODE_NOT_LEADER)
    for field in ("request_id", "auction", "committed_log_index", "known_leader_id"):
        assert not result.HasField(field)


def test_client_result_carries_winning_amount_uuid_and_name() -> None:
    result = auction.ClientResult(
        code=auction.RESULT_CODE_OK,
        auction=auction.Auction(
            auction_id="A001", item_name="Laptop", starting_price_lkr=50_000,
            status=auction.AUCTION_STATUS_CLOSED, highest_bid_lkr=60_000,
            highest_bidder_id=BOB_UUID, highest_bidder_name="Bob",
        ),
        committed_log_index=5,
    )
    decoded = auction.ClientResult.FromString(result.SerializeToString())
    assert decoded == result
    assert decoded.HasField("auction")
    assert decoded.auction.HasField("highest_bidder_name")
    assert decoded.auction.highest_bidder_name == "Bob"


def test_legacy_bid_request_decodes_without_name() -> None:
    # Serialized with the Phase 1 schema, before bidder_name existed.
    payload = bytes.fromhex("0a0272321204413030311a0c616c6963652d6c656761637920d8ad03")
    decoded = auction.BidRequest.FromString(payload)
    assert (decoded.request_id, decoded.auction_id) == ("r2", "A001")
    assert (decoded.bidder_id, decoded.amount_lkr) == ("alice-legacy", 55_000)
    assert not decoded.HasField("bidder_name")


def test_legacy_client_result_decodes_snapshot_without_name() -> None:
    # Serialized with the Phase 1 schema, before highest_bidder_name existed.
    payload = bytes.fromhex("08011a1a0a0441303031200228d8ad03320c616c6963652d6c65676163792004")
    decoded = auction.ClientResult.FromString(payload)
    assert decoded.code == auction.RESULT_CODE_OK
    assert decoded.committed_log_index == 4
    assert decoded.auction.auction_id == "A001"
    assert decoded.auction.status == auction.AUCTION_STATUS_CLOSED
    assert (decoded.auction.highest_bidder_id, decoded.auction.highest_bid_lkr) == ("alice-legacy", 55_000)
    assert not decoded.auction.HasField("highest_bidder_name")


def test_enums() -> None:
    groups = [
        (auction.ResultCode, "RESULT_CODE", {
            "UNSPECIFIED", "OK", "INVALID_INPUT", "ALREADY_EXISTS", "NOT_FOUND",
            "BID_TOO_LOW", "AUCTION_CLOSED", "STILL_OPEN", "NO_BIDS", "ID_CONFLICT",
            "NOT_LEADER", "NO_QUORUM", "RETRY",
        }),
        (auction.NodeRole, "NODE_ROLE", {"UNSPECIFIED", "FOLLOWER", "CANDIDATE", "LEADER"}),
        (auction.AuctionStatus, "AUCTION_STATUS", {"UNSPECIFIED", "OPEN", "CLOSED"}),
    ]
    for enum, prefix, names in groups:
        assert set(enum.keys()) == {f"{prefix}_{name}" for name in names}
        assert enum.Value(f"{prefix}_UNSPECIFIED") == 0


@pytest.mark.parametrize("descriptor", [auction.DESCRIPTOR, cluster.DESCRIPTOR])
def test_field_numbers_are_unique_within_each_message(descriptor) -> None:
    for message in descriptor.message_types_by_name.values():
        numbers = [field.number for field in message.fields]
        assert len(set(numbers)) == len(numbers), message.full_name


def test_node_status_round_trip() -> None:
    status = auction.NodeStatus(
        node_id="n2", role=auction.NODE_ROLE_FOLLOWER, current_term=3,
        known_leader_id="n1", voted_for="n1", last_log_index=8, last_log_term=3,
        commit_index=7, last_applied=6, logical_clock=48, suspected_peers=["n3"],
    )
    assert auction.NodeStatus.FromString(status.SerializeToString()) == status
    isolated = auction.NodeStatus(node_id="n3", role=auction.NODE_ROLE_CANDIDATE)
    assert not isolated.HasField("known_leader_id")
    assert not isolated.HasField("voted_for")


@pytest.mark.parametrize(("count", "majority"), [(3, 2), (5, 3)])
def test_local_configuration_examples(count: int, majority: int) -> None:
    path = ROOT / "configs" / f"cluster-{count}.example.json"
    config = json.loads(path.read_text(encoding="utf-8"))
    nodes = config["nodes"]
    assert len(nodes) == count
    assert len(nodes) // 2 + 1 == majority
    assert [node["id"] for node in nodes] == [f"n{i}" for i in range(1, count + 1)]
    ports = [node["port"] for node in nodes]
    assert all(type(port) is int and 0 < port <= 65_535 for port in ports)
    assert ports == list(range(50_051, 50_051 + count))
    assert {node["host"] for node in nodes} == {"127.0.0.1"}
    assert [node["database_path"] for node in nodes] == [
        f"runtime/n{i}/auction.sqlite3" for i in range(1, count + 1)
    ]
    assert config["logging_level"] in {"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"}
    timing_fields = (
        "heartbeat_interval_ms", "election_timeout_min_ms", "election_timeout_max_ms",
        "rpc_deadline_ms", "client_operation_timeout_ms",
    )
    for field in timing_fields:
        assert type(config[field]) is int and config[field] > 0
    assert config["heartbeat_interval_ms"] < config["election_timeout_min_ms"]
    assert config["election_timeout_min_ms"] <= config["election_timeout_max_ms"]
    assert config["rpc_deadline_ms"] < config["client_operation_timeout_ms"]


def test_loopback_grpc_connectivity() -> None:
    # Transport fixtures only: no auction database, vote decisions, or consensus state.
    class TestStatusService(auction_grpc.AuctionServiceServicer):
        def GetNodeStatus(self, request, context):
            return auction.NodeStatus(node_id="test-node", role=auction.NODE_ROLE_FOLLOWER)

    class TestClusterService(cluster_grpc.ClusterServiceServicer):
        def RequestVote(self, request, context):
            return cluster.RequestVoteResponse(term=request.term, vote_granted=False)

    with ThreadPoolExecutor(max_workers=2) as executor:
        server = grpc.server(executor)
        auction_grpc.add_AuctionServiceServicer_to_server(TestStatusService(), server)
        cluster_grpc.add_ClusterServiceServicer_to_server(TestClusterService(), server)
        port = server.add_insecure_port("127.0.0.1:0")
        assert port > 0
        server.start()
        try:
            with grpc.insecure_channel(f"127.0.0.1:{port}") as channel:
                status = auction_grpc.AuctionServiceStub(channel).GetNodeStatus(
                    auction.StatusQuery(), timeout=3
                )
                assert status.node_id == "test-node"
                reply = cluster_grpc.ClusterServiceStub(channel).RequestVote(
                    cluster.RequestVoteRequest(term=7, candidate_id="test-peer"), timeout=3
                )
                assert reply.term == 7
                assert not reply.vote_granted
        finally:
            server.stop(0).wait(timeout=3)
