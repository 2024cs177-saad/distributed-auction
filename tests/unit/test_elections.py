"""Elections: a majority picks one leader, and never two in the same term."""

import threading
import time

import pytest

from proto import auction_pb2 as auction
from proto import cluster_pb2 as cluster
from src.contracts import HardState, StorageError, TransportError
from src.election import RaftConsensus
from tests.unit.fakes import (
    FakeFailureMonitor,
    FakeHardStateStore,
    FakeLogicalClock,
    FakeNetwork,
    FakePeerTransport,
    FakeReplication,
)

FOLLOWER = auction.NODE_ROLE_FOLLOWER
CANDIDATE = auction.NODE_ROLE_CANDIDATE
LEADER = auction.NODE_ROLE_LEADER


def test_nothing_happens_before_the_timeout(make_cluster) -> None:
    nodes = make_cluster()
    nodes.nodes["n1"].on_timer(nodes.time)
    assert nodes.role("n1") == FOLLOWER
    assert nodes.term("n1") == 0


@pytest.mark.parametrize("size", [1, 3, 5])
def test_one_node_becomes_leader(make_cluster, size) -> None:
    nodes = make_cluster(size)
    nodes.time_out("n1")
    assert nodes.leaders() == ["n1"]
    assert nodes.nodes["n1"].leader_id() == "n1"
    assert all(nodes.term(node_id) == 1 for node_id in nodes.node_ids)
    assert nodes.stores["n1"].load_hard_state() == HardState(1, "n1")


def test_new_leader_adds_one_no_op_for_its_term(make_cluster) -> None:
    nodes = make_cluster()
    nodes.time_out("n1")
    (entry,) = nodes.logs["n1"].entries_from(1, limit=10)
    assert (entry.log_index, entry.term) == (1, 1)
    assert entry.WhichOneof("command") == "no_op"
    assert entry.logical_clock > 0


def test_node_cut_off_from_the_majority_never_wins(make_cluster) -> None:
    nodes = make_cluster()
    nodes.network.isolate("n1")
    for expected_term in range(1, 6):
        nodes.time_out("n1")
        assert nodes.role("n1") == CANDIDATE
        assert nodes.term("n1") == expected_term
    nodes.time_out("n2")
    assert nodes.leaders() == ["n2"]


def test_majority_counts_nodes_that_are_down(make_cluster) -> None:
    nodes = make_cluster(5)
    for down in ("n3", "n4", "n5"):
        nodes.network.isolate(down)
    nodes.time_out("n1")
    assert nodes.leaders() == []  # Two votes out of five.
    nodes.network.heal()
    for down in ("n4", "n5"):
        nodes.network.isolate(down)
    nodes.time_out("n1")
    assert nodes.leaders() == ["n1"]  # Three out of five.


def test_starting_an_election_restarts_the_timer(make_cluster) -> None:
    nodes = make_cluster()
    nodes.network.isolate("n1")
    nodes.time_out("n1")
    assert not nodes.monitors["n1"].election_timeout_expired(nodes.time)


def test_late_vote_from_an_earlier_term_is_ignored(make_cluster) -> None:
    nodes = make_cluster()
    nodes.network.isolate("n3")
    voter = nodes.nodes["n2"]

    class SlowVoter:
        def handle_request_vote(self, request):
            response = voter.handle_request_vote(request)
            nodes.hold_calls = True
            nodes.time_out("n1")  # n1 moves to term 2 before this reply arrives.
            return response

    nodes.network.add_node("n2", SlowVoter())
    nodes.time_out("n1")
    assert voter.status().voted_for == "n1"
    assert voter.status().current_term == 1
    assert nodes.role("n1") == CANDIDATE
    assert nodes.term("n1") == 2


def test_vote_request_is_not_sent_after_the_election_is_over(make_cluster) -> None:
    nodes = make_cluster()
    nodes.hold_calls = True
    nodes.time_out("n1")
    nodes.nodes["n1"].handle_request_vote(
        cluster.RequestVoteRequest(term=2, candidate_id="n2")
    )
    nodes.release_calls()
    assert nodes.term("n3") == 0  # n3 never heard about term 1.


def test_repeated_yes_from_one_node_counts_once(make_cluster) -> None:
    nodes = make_cluster(5)
    for down in ("n3", "n4", "n5"):
        nodes.network.isolate(down)
    nodes.hold_calls = True
    nodes.time_out("n1")
    nodes.held_calls *= 3
    nodes.release_calls()
    assert nodes.role("n1") == CANDIDATE


def test_split_vote_is_solved_by_a_later_election(make_cluster) -> None:
    nodes = make_cluster()
    nodes.network.isolate("n3")
    nodes.hold_calls = True
    nodes.time_out("n1")
    nodes.time_out("n2")
    nodes.release_calls()  # Each has already voted for itself.
    assert nodes.leaders() == []
    nodes.time_out("n2")
    assert nodes.leaders() == ["n2"]
    assert nodes.term("n2") == 2


def test_outdated_candidate_loses_and_an_up_to_date_node_wins(make_cluster) -> None:
    nodes = make_cluster()
    for node_id in ("n2", "n3"):
        nodes.logs[node_id].append_local(
            cluster.LogEntry(log_index=1, term=1, no_op=cluster.NoOp())
        )
        nodes.stores[node_id].save_hard_state(HardState(1, None))
        nodes.restart(node_id)
    nodes.time_out("n1")
    nodes.time_out("n1")
    assert nodes.leaders() == []
    nodes.time_out("n2")
    assert nodes.leaders() == ["n2"]


def test_candidate_steps_down_when_a_reply_has_a_higher_term(make_cluster) -> None:
    nodes = make_cluster()
    nodes.stores["n2"].save_hard_state(HardState(7, None))
    nodes.restart("n2")
    nodes.network.isolate("n3")
    nodes.time_out("n1")
    assert nodes.role("n1") == FOLLOWER
    assert nodes.stores["n1"].load_hard_state() == HardState(7, None)


def test_leader_steps_down_for_a_higher_term(make_cluster) -> None:
    nodes = make_cluster()
    nodes.time_out("n1")
    nodes.nodes["n1"].handle_request_vote(
        cluster.RequestVoteRequest(term=2, candidate_id="n2")
    )
    assert nodes.role("n1") == FOLLOWER
    assert nodes.nodes["n1"].leader_id() is None


def test_election_does_not_start_if_the_term_cannot_be_saved(make_cluster) -> None:
    nodes = make_cluster()
    nodes.stores["n1"].fail_saves = True
    with pytest.raises(StorageError):
        nodes.time_out("n1")
    assert nodes.role("n1") == FOLLOWER
    assert nodes.term("n1") == nodes.term("n2") == 0


def test_slow_peers_do_not_block_the_timer() -> None:
    release = threading.Event()

    class StuckTransport:
        def request_vote(self, peer_id, request, *, deadline):
            release.wait(timeout=5)
            return cluster.RequestVoteResponse(term=request.term, vote_granted=True)

        def append_entries(self, peer_id, request, *, deadline):
            raise TransportError("only votes are answered")

    monitor = FakeFailureMonitor()
    node = RaftConsensus(
        "n1", ["n2", "n3"], hard_state_store=FakeHardStateStore(),
        replication=FakeReplication(), clock=FakeLogicalClock(), monitor=monitor,
        transport=StuckTransport(),
    )
    monitor.expire()
    try:
        node.on_timer(time.monotonic())  # Would hang here if it waited for replies.
        assert node.status().role == CANDIDATE
    finally:
        release.set()
    deadline = time.monotonic() + 5
    while node.status().role != LEADER and time.monotonic() < deadline:
        time.sleep(0.005)
    assert node.status().role == LEADER


def test_never_two_leaders_in_one_term_with_real_threads() -> None:
    network = FakeNetwork()
    node_ids = ["n1", "n2", "n3"]
    monitors = {node_id: FakeFailureMonitor() for node_id in node_ids}
    logs = {node_id: FakeReplication() for node_id in node_ids}
    nodes = {}
    for node_id in node_ids:
        nodes[node_id] = RaftConsensus(
            node_id, [peer for peer in node_ids if peer != node_id],
            hard_state_store=FakeHardStateStore(), replication=logs[node_id],
            clock=FakeLogicalClock(), monitor=monitors[node_id],
            transport=FakePeerTransport(node_id, network), rpc_deadline=5.0,
        )
        network.add_node(node_id, nodes[node_id])

    def compete(node_id: str) -> None:
        for _ in range(30):
            monitors[node_id].expire()
            nodes[node_id].on_timer(time.monotonic())
            time.sleep(0.001)

    threads = [threading.Thread(target=compete, args=(node_id,)) for node_id in node_ids]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=20)
        assert not thread.is_alive()

    # Every leader writes one no-op in its own term, so the logs show who won.
    winning_terms = [
        entry.term for log in logs.values() for entry in log.entries_from(1, limit=1000)
    ]
    assert winning_terms
    assert len(winning_terms) == len(set(winning_terms))
