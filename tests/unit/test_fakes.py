"""Checks that the test fakes follow the shared contracts."""

import inspect

import pytest

from proto import auction_pb2 as auction
from proto import cluster_pb2 as cluster
from src import contracts
from src.contracts import HardState, LogProgress, MergeResult, StorageError, TransportError
from tests.unit.fakes import (
    FakeFailureMonitor,
    FakeHardStateStore,
    FakeLogicalClock,
    FakeNetwork,
    FakePeerTransport,
    FakeReplication,
)


def no_op(index: int, term: int) -> cluster.LogEntry:
    return cluster.LogEntry(log_index=index, term=term, no_op=cluster.NoOp())


def bid(index: int, term: int, request_id: str) -> cluster.LogEntry:
    return cluster.LogEntry(
        log_index=index, term=term, bid=auction.BidRequest(request_id=request_id)
    )


def log_with_terms(*terms: int) -> FakeReplication:
    log = FakeReplication()
    for index, term in enumerate(terms, start=1):
        log.append_local(no_op(index, term))
    return log


@pytest.mark.parametrize(
    ("fake", "protocol", "left_out"),
    [
        (FakeHardStateStore, contracts.HardStateStore, set()),
        (FakeLogicalClock, contracts.LogicalClock, set()),
        (FakeFailureMonitor, contracts.FailureMonitor, set()),
        (FakeReplication, contracts.Replication, {"auction_snapshot", "recorded_request"}),
        (FakePeerTransport, contracts.PeerTransport, set()),
    ],
)
def test_fake_signatures_match_contract(fake, protocol, left_out) -> None:
    for name, method in vars(protocol).items():
        if name.startswith("_") or name in left_out:
            continue
        assert inspect.signature(getattr(fake, name)) == inspect.signature(method), name


def test_hard_state_store_keeps_one_vote_per_term() -> None:
    store = FakeHardStateStore()
    assert store.load_hard_state() == HardState(0, None)
    store.save_hard_state(HardState(1, None))
    store.save_hard_state(HardState(1, "node1"))
    store.save_hard_state(HardState(1, "node1"))
    for bad in (HardState(1, "node2"), HardState(1, None), HardState(0, None)):
        with pytest.raises(ValueError):
            store.save_hard_state(bad)
    store.fail_saves = True
    with pytest.raises(StorageError):
        store.save_hard_state(HardState(2, None))
    assert store.load_hard_state() == HardState(1, "node1")


def test_logical_clock_moves_past_local_and_remote_values() -> None:
    clock = FakeLogicalClock()
    assert clock.tick() == 1
    assert clock.update(10) == 11
    assert clock.update(3) == 12
    assert clock.value() == 12
    with pytest.raises(ValueError):
        clock.update(-1)


def test_failure_monitor_expires_only_when_told() -> None:
    monitor = FakeFailureMonitor()
    assert not monitor.election_timeout_expired(1_000_000.0)
    monitor.expire()
    assert monitor.election_timeout_expired(0.0)
    monitor.record_leader_contact("node2", 5.0)
    assert monitor.election_timeout_expired(5.0)  # Contact alone never resets the timer.
    monitor.reset_election_deadline(5.0)
    assert not monitor.election_timeout_expired(5.0)
    assert monitor.reset_count == 1
    assert monitor.snapshot(5.0).last_leader_contact == 5.0
    assert monitor.snapshot(5.0).last_peer_contacts == (("node2", 5.0),)


def test_replication_append_and_read() -> None:
    log = FakeReplication()
    assert log.progress() == LogProgress(0, 0, 0, 0)
    log.append_local(no_op(1, 1))
    log.append_local(no_op(2, 3))
    assert log.progress() == LogProgress(2, 3, 0, 0)
    assert [log.term_at(index) for index in range(4)] == [0, 1, 3, None]
    assert log.entries_from(1, limit=1) == (no_op(1, 1),)
    assert log.entries_from(3, limit=5) == ()
    bad_entries = [no_op(4, 3), no_op(3, 2), cluster.LogEntry(log_index=3, term=3)]
    for bad in bad_entries:  # A gap, a falling term and a missing command.
        with pytest.raises(ValueError):
            log.append_local(bad)


def test_replication_entries_are_detached_copies() -> None:
    log = log_with_terms(1)
    log.entries_from(1, limit=1)[0].term = 99
    assert log.term_at(1) == 1


def test_replication_merge() -> None:
    log = log_with_terms(1, 1, 1)
    # The earlier log is missing or different.
    assert log.merge_entries(5, 1, []) == MergeResult(False, None)
    assert log.merge_entries(2, 2, [no_op(3, 2)]) == MergeResult(False, None)
    # A heartbeat or repeated batch never removes later entries.
    assert log.merge_entries(1, 1, []) == MergeResult(True, 1)
    assert log.merge_entries(0, 0, [no_op(1, 1)]) == MergeResult(True, 1)
    assert log.progress().last_log_index == 3
    # A conflicting uncommitted tail is replaced.
    assert log.merge_entries(1, 1, [no_op(2, 2)]) == MergeResult(True, 2)
    assert log.progress() == LogProgress(2, 2, 0, 0)
    # New entries are added after ones already stored.
    assert log.merge_entries(1, 1, [no_op(2, 2), no_op(3, 2)]) == MergeResult(True, 3)
    assert log.progress().last_log_index == 3


def test_replication_never_replaces_committed_entries() -> None:
    log = log_with_terms(1, 1)
    log.advance_commit(2)
    with pytest.raises(StorageError):
        log.merge_entries(1, 1, [no_op(2, 2)])
    assert log.progress() == LogProgress(2, 1, 2, 0)


def test_replication_commit_and_apply() -> None:
    log = log_with_terms(1)
    log.append_local(bid(2, 1, "r1"))
    with pytest.raises(ValueError):
        log.advance_commit(3)
    with pytest.raises(ValueError):
        log.apply_committed(1)
    log.advance_commit(2)
    log.advance_commit(1)  # Never moves back.
    assert log.result_at(2) is None
    log.apply_committed(2)
    log.apply_committed(1)
    assert log.progress() == LogProgress(2, 1, 2, 2)
    assert log.result_at(1) is None  # A no-op has no result.
    assert log.result_at(2).request_id == "r1"
    assert log.result_at(2).committed_log_index == 2


class RecordingNode:
    """Counts vote requests and always says yes."""

    def __init__(self) -> None:
        self.votes_handled = 0

    def handle_request_vote(self, request):
        if not request.candidate_id:
            raise ValueError("candidate_id is empty")
        self.votes_handled += 1
        return cluster.RequestVoteResponse(term=request.term, vote_granted=True)

    def handle_append_entries(self, request):
        return cluster.AppendEntriesResponse(term=request.term, success=True, match_index=0)


def test_peer_transport_delivers_blocks_and_heals() -> None:
    network = FakeNetwork(clock=lambda: 0.0)
    node1, node2 = RecordingNode(), RecordingNode()
    network.add_node("node1", node1)
    network.add_node("node2", node2)
    transport = FakePeerTransport("node1", network)
    vote = cluster.RequestVoteRequest(term=1, candidate_id="node1")
    heartbeat = cluster.AppendEntriesRequest(term=1, leader_id="node1")

    assert transport.request_vote("node2", vote, deadline=1.0).vote_granted
    assert transport.append_entries("node2", heartbeat, deadline=1.0).success

    # Request lost: node2 never sees it.
    network.block("node1", "node2")
    with pytest.raises(TransportError):
        transport.request_vote("node2", vote, deadline=1.0)
    assert node2.votes_handled == 1

    # Only the reply lost: node2 handled it, but node1 cannot know.
    network.heal()
    network.block("node2", "node1")
    with pytest.raises(TransportError):
        transport.request_vote("node2", vote, deadline=1.0)
    assert node2.votes_handled == 2

    network.heal()
    network.isolate("node2")
    with pytest.raises(TransportError):
        transport.append_entries("node2", heartbeat, deadline=1.0)
    network.heal()
    assert transport.append_entries("node2", heartbeat, deadline=1.0).success


def test_peer_transport_errors() -> None:
    network = FakeNetwork(clock=lambda: 5.0)
    network.add_node("node2", RecordingNode())
    transport = FakePeerTransport("node1", network)
    vote = cluster.RequestVoteRequest(term=1, candidate_id="node1")
    with pytest.raises(TransportError):
        transport.request_vote("node2", vote, deadline=5.0)
    with pytest.raises(ValueError):
        transport.request_vote("node9", vote, deadline=6.0)
    with pytest.raises(TransportError):  # The receiver rejected a malformed request.
        transport.request_vote("node2", cluster.RequestVoteRequest(term=1), deadline=6.0)
