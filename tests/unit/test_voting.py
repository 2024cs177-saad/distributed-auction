"""Voting rules: at most one vote per term, and never for an outdated log."""

from concurrent.futures import ThreadPoolExecutor
import threading

import pytest

from proto import auction_pb2 as auction
from proto import cluster_pb2 as cluster
from src.contracts import HardState, StorageError
from src.election import RaftConsensus
from tests.unit.fakes import (
    FakeFailureMonitor,
    FakeHardStateStore,
    FakeLogicalClock,
    FakeNetwork,
    FakePeerTransport,
    FakeReplication,
)


class Voter:
    """Node n1 of a three-node cluster, together with its fakes."""

    def __init__(self, *log_terms: int) -> None:
        self.store = FakeHardStateStore()
        self.log = FakeReplication()
        for index, term in enumerate(log_terms, start=1):
            self.log.append_local(
                cluster.LogEntry(log_index=index, term=term, no_op=cluster.NoOp())
            )
        self.restart()

    def restart(self) -> None:
        """Lose everything in memory; keep only the saved state and the log."""
        self.monitor = FakeFailureMonitor()
        self.node = RaftConsensus(
            "n1",
            ["n2", "n3"],
            hard_state_store=self.store,
            replication=self.log,
            clock=FakeLogicalClock(),
            monitor=self.monitor,
            transport=FakePeerTransport("n1", FakeNetwork()),
        )

    def ask(
        self, candidate: str, term: int, last_index: int = 0, last_term: int = 0
    ) -> cluster.RequestVoteResponse:
        return self.node.handle_request_vote(
            cluster.RequestVoteRequest(
                term=term,
                candidate_id=candidate,
                last_log_index=last_index,
                last_log_term=last_term,
            )
        )


def test_new_node_is_a_follower_with_no_leader() -> None:
    voter = Voter()
    assert voter.node.leader_id() is None
    assert voter.monitor.reset_count == 1
    assert voter.node.status() == auction.NodeStatus(
        node_id="n1", role=auction.NODE_ROLE_FOLLOWER
    )


def new_node(node_id="n1", peer_ids=("n2", "n3"), **settings) -> RaftConsensus:
    return RaftConsensus(
        node_id, peer_ids, hard_state_store=FakeHardStateStore(),
        replication=FakeReplication(), clock=FakeLogicalClock(),
        monitor=FakeFailureMonitor(), transport=FakePeerTransport("n1", FakeNetwork()),
        **settings,
    )


@pytest.mark.parametrize(
    ("node_id", "peer_ids"),
    [("", ["n2"]), ("n1", ["n2", ""]), ("n1", ["n1", "n2"]), ("n1", ["n2", "n2"])],
)
def test_node_ids_must_be_nonempty_and_unique(node_id, peer_ids) -> None:
    with pytest.raises(ValueError, match="nonempty and unique"):
        new_node(node_id, peer_ids)


@pytest.mark.parametrize("name", ["heartbeat_interval", "rpc_deadline"])
@pytest.mark.parametrize("seconds", [0, -0.1, float("nan"), float("inf"), float("-inf")])
def test_times_must_be_positive_and_finite(name, seconds) -> None:
    with pytest.raises(ValueError, match="positive and finite"):
        new_node(**{name: seconds})


def test_whole_seconds_are_valid_times() -> None:
    new_node(heartbeat_interval=1, rpc_deadline=2)


def test_status_reports_term_vote_log_and_suspicion() -> None:
    voter = Voter(1, 2)
    voter.log.advance_commit(1)
    voter.monitor.set_suspected("n3")
    voter.ask("n2", term=3, last_index=2, last_term=2)
    assert voter.node.status() == auction.NodeStatus(
        node_id="n1",
        role=auction.NODE_ROLE_FOLLOWER,
        current_term=3,
        voted_for="n2",
        last_log_index=2,
        last_log_term=2,
        commit_index=1,
        suspected_peers=["n3"],
    )


def test_same_candidate_gets_yes_twice() -> None:
    voter = Voter()
    for _ in range(2):
        response = voter.ask("n2", term=1)
        assert response.vote_granted
        assert response.term == 1


def test_second_candidate_in_same_term_gets_no() -> None:
    voter = Voter()
    assert voter.ask("n2", term=1).vote_granted
    assert not voter.ask("n3", term=1).vote_granted
    assert voter.store.load_hard_state() == HardState(1, "n2")


def test_new_term_allows_a_new_vote() -> None:
    voter = Voter()
    assert voter.ask("n2", term=1).vote_granted
    assert voter.ask("n3", term=2).vote_granted
    assert voter.store.load_hard_state() == HardState(2, "n3")


def test_old_term_gets_no_and_learns_the_current_term() -> None:
    voter = Voter()
    voter.ask("n2", term=5)
    response = voter.ask("n3", term=4)
    assert not response.vote_granted
    assert response.term == 5
    assert voter.store.load_hard_state() == HardState(5, "n2")


@pytest.mark.parametrize(
    ("last_index", "last_term", "granted"),
    [
        (0, 0, False),  # Empty log.
        (9, 1, False),  # Longer, but its last entry is from an older term.
        (2, 2, False),  # Same last term, but shorter.
        (3, 2, True),  # Identical.
        (4, 2, True),  # Same last term, longer.
        (1, 3, True),  # Shorter, but its last entry is from a newer term.
    ],
)
def test_vote_depends_on_how_new_the_log_is(last_index, last_term, granted) -> None:
    voter = Voter(1, 2, 2)
    response = voter.ask("n2", term=4, last_index=last_index, last_term=last_term)
    assert response.vote_granted is granted


def test_refusing_an_old_log_still_moves_to_the_higher_term() -> None:
    voter = Voter(1)
    response = voter.ask("n2", term=7)
    assert not response.vote_granted
    assert response.term == 7
    assert voter.store.load_hard_state() == HardState(7, None)
    # The vote was not used up, so a candidate with a good log can still get it.
    assert voter.ask("n3", term=7, last_index=1, last_term=1).vote_granted


def test_restarted_node_still_refuses_a_second_candidate() -> None:
    voter = Voter()
    assert voter.ask("n2", term=1).vote_granted
    voter.restart()
    assert not voter.ask("n3", term=1).vote_granted
    assert voter.ask("n2", term=1).vote_granted


def test_only_a_granted_vote_restarts_the_election_timer() -> None:
    voter = Voter(1)
    voter.monitor.expire()
    voter.ask("n2", term=2)  # Refused: older log.
    assert voter.monitor.election_timeout_expired(0.0)
    voter.ask("n2", term=2, last_index=1, last_term=1)
    assert not voter.monitor.election_timeout_expired(0.0)


@pytest.mark.parametrize(
    "bad",
    [
        {"candidate": "", "term": 9},
        {"candidate": "stranger", "term": 9},
        {"candidate": "n1", "term": 9},  # A node never asks itself.
        {"candidate": "n2", "term": 0},
        {"candidate": "n2", "term": 2**63},  # Does not fit in SQLite.
        {"candidate": "n2", "term": 9, "last_index": 2**63, "last_term": 1},
        {"candidate": "n2", "term": 9, "last_index": 1, "last_term": 0},
        {"candidate": "n2", "term": 9, "last_index": 0, "last_term": 1},
        {"candidate": "n2", "term": 9, "last_index": 1, "last_term": 10},
    ],
)
def test_malformed_request_changes_nothing(bad) -> None:
    voter = Voter()
    voter.ask("n2", term=1)
    before = voter.node.status()
    resets = voter.monitor.reset_count
    with pytest.raises(ValueError):
        voter.ask(**bad)
    assert voter.node.status() == before
    assert voter.store.load_hard_state() == HardState(1, "n2")
    assert voter.monitor.reset_count == resets


def test_failed_save_is_never_a_yes() -> None:
    voter = Voter()
    voter.store.fail_saves = True
    with pytest.raises(StorageError):
        voter.ask("n2", term=1)
    assert voter.node.status().current_term == 0
    assert voter.monitor.reset_count == 1
    # Once the disk works again, the vote is still free to give.
    voter.store.fail_saves = False
    assert voter.ask("n3", term=1).vote_granted


def test_disagreement_with_the_disk_is_a_storage_error() -> None:
    voter = Voter()
    voter.store.save_hard_state(HardState(1, "n3"))  # Changed behind the node's back.
    with pytest.raises(StorageError):
        voter.ask("n2", term=1)
    assert voter.store.load_hard_state() == HardState(1, "n3")


def test_simultaneous_candidates_never_both_win() -> None:
    voter = Voter()
    with ThreadPoolExecutor(max_workers=2) as pool:
        for term in range(1, 101):
            start = threading.Barrier(2)

            def ask(candidate: str) -> bool:
                start.wait(timeout=5)
                return voter.ask(candidate, term).vote_granted

            assert sorted(pool.map(ask, ["n2", "n3"])) == [False, True]
