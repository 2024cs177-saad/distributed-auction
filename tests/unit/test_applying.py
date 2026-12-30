"""Committed entries are applied in the background, without delaying any answer."""

import threading

import pytest

from proto import auction_pb2 as auction
from proto import cluster_pb2 as cluster
from src.contracts import LogProgress, StorageError
from src.election import RaftConsensus
from tests.unit.fake_cluster import FakeCluster
from tests.unit.fakes import (
    FakeFailureMonitor,
    FakeHardStateStore,
    FakeLogicalClock,
    FakeNetwork,
    FakePeerTransport,
    FakeReplication,
)
from tests.unit.observers import BackgroundCalls


def append(
    prev: int = 0, count: int = 0, commit: int = 0, term: int = 1
) -> cluster.AppendEntriesRequest:
    """Entries of term 1 from leader n2, placed after entry `prev`."""
    return cluster.AppendEntriesRequest(
        term=term, leader_id="n2", prev_log_index=prev, prev_log_term=min(prev, 1),
        leader_commit=commit,
        entries=[
            cluster.LogEntry(log_index=index, term=1, logical_clock=1, no_op=cluster.NoOp())
            for index in range(prev + 1, prev + count + 1)
        ],
    )


def test_reply_does_not_wait_for_applying(make_cluster) -> None:
    nodes = make_cluster()
    log = nodes.logs["n1"]
    nodes.hold_calls = True
    response = nodes.nodes["n1"].handle_append_entries(append(count=3, commit=3))
    assert (response.success, response.match_index) == (True, 3)
    assert log.progress() == LogProgress(3, 1, 3, 0)  # Saved and committed, not applied.
    nodes.release_calls()
    assert log.progress() == LogProgress(3, 1, 3, 3)


def test_no_worker_starts_when_there_is_nothing_to_apply() -> None:
    nodes = FakeCluster()
    node = nodes.nodes["n1"]
    node.handle_append_entries(append(count=2, commit=1))
    nodes.hold_calls = True
    node.handle_append_entries(append(prev=2, commit=1))
    node.handle_append_entries(append(prev=2))
    assert nodes.held_calls == []


def test_entries_committed_before_a_restart_are_applied_after_it() -> None:
    nodes = FakeCluster()
    nodes.hold_calls = True
    nodes.nodes["n1"].handle_append_entries(append(count=3, commit=3))
    nodes.restart("n1")  # The waiting worker is lost.
    nodes.release_calls()
    assert nodes.logs["n1"].progress().last_applied == 0
    nodes.nodes["n1"].handle_append_entries(append())  # Even if this leader confirms less.
    assert nodes.logs["n1"].progress() == LogProgress(3, 1, 3, 3)


class SlowLog(FakeReplication):
    """Applying waits until the test releases it."""

    def __init__(self) -> None:
        super().__init__()
        self.started, self.release = threading.Event(), threading.Event()
        self.running = self.most_running = 0
        self._count = threading.Lock()

    def apply_committed(self, through_index: int) -> None:
        with self._count:
            self.running += 1
            self.most_running = max(self.most_running, self.running)
        self.started.set()
        assert self.release.wait(timeout=10)
        super().apply_committed(through_index)
        with self._count:
            self.running -= 1


def threaded_node(log: FakeReplication, calls: BackgroundCalls) -> RaftConsensus:
    return RaftConsensus(
        "n1", ["n2", "n3"], hard_state_store=FakeHardStateStore(), replication=log,
        clock=FakeLogicalClock(), monitor=FakeFailureMonitor(),
        transport=FakePeerTransport("n1", FakeNetwork()), run_in_background=calls.run,
    )


def test_slow_applying_blocks_nothing_and_only_one_worker_runs() -> None:
    log, workers, messages = SlowLog(), BackgroundCalls(), BackgroundCalls()
    node = threaded_node(log, workers)
    node.handle_append_entries(append(count=1, commit=1))
    assert log.started.wait(timeout=5)

    def use_the_node() -> None:
        for index in range(1, 6):
            assert node.handle_append_entries(append(index, 1, index + 1)).match_index == index + 1
        node.on_timer(0.0)
        assert node.status().commit_index == 6
        vote = cluster.RequestVoteRequest(
            term=2, candidate_id="n3", last_log_index=6, last_log_term=1
        )
        assert node.handle_request_vote(vote).vote_granted

    try:
        messages.run(use_the_node)
        messages.wait(timeout=5)  # Would fail here if applying held the lock.
        assert log.progress().last_applied == 0
    finally:
        log.release.set()
    workers.wait()
    assert log.most_running == 1
    assert log.progress() == LogProgress(6, 1, 6, 6)  # Includes the later commits.


def test_a_commit_that_arrives_while_the_worker_finishes_is_not_forgotten() -> None:
    for _ in range(20):
        log, workers = FakeReplication(), BackgroundCalls()
        node = threaded_node(log, workers)
        for index in range(30):
            node.handle_append_entries(append(index, 1, index + 1))
        workers.wait()
        assert log.progress() == LogProgress(30, 1, 30, 30)


@pytest.mark.parametrize("error", [StorageError("disk is busy"), KeyError("bug in the rules")])
def test_failed_applying_is_retried_later_and_saves_are_still_confirmed(error) -> None:
    nodes = FakeCluster()
    node, log = nodes.nodes["n1"], nodes.logs["n1"]
    apply_committed, attempts = log.apply_committed, []

    def fail(through_index: int) -> None:
        attempts.append(through_index)
        raise error

    log.apply_committed = fail
    assert node.handle_append_entries(append(count=1, commit=1)).match_index == 1
    assert node.leader_id() is None  # Stopped until the next message checks the log.
    for index in range(1, 5):
        assert node.handle_append_entries(append(index, 1, index + 1)).match_index == index + 1
        assert node.leader_id() == "n2"
    assert attempts == [1]  # Not again with every message.

    nodes.time += 1.0
    node.handle_append_entries(append(5, commit=5))
    assert attempts == [1, 5]
    log.apply_committed = apply_committed
    nodes.time += 1.0
    node.handle_append_entries(append(5, commit=5))
    assert log.progress() == LogProgress(5, 1, 5, 5)


def test_missing_entry_found_while_applying_stops_the_node() -> None:
    nodes = FakeCluster()
    node, log = nodes.nodes["n1"], nodes.logs["n1"]
    node.handle_append_entries(append(count=3))
    log.lost_index = 2
    # The fake log does not see the gap when it matches entry 3, but applying does.
    node.handle_append_entries(append(3, commit=3))
    vote = cluster.RequestVoteRequest(
        term=2, candidate_id="n2", last_log_index=9, last_log_term=2
    )
    for _ in range(3):
        nodes.time += 1.0
        with pytest.raises(StorageError):
            node.handle_append_entries(append(3, commit=3))
        with pytest.raises(StorageError):
            node.handle_request_vote(vote)
        with pytest.raises(StorageError):
            nodes.time_out("n1")
        assert node.leader_id() is None
    assert nodes.term("n2") == nodes.term("n3") == 0  # It asked nobody for a vote.

    log.lost_index = None
    assert node.handle_append_entries(append(3, commit=3, term=2)).match_index == 3
    assert log.progress().last_applied == 3


def test_leader_that_cannot_apply_stops_leading() -> None:
    nodes = FakeCluster()
    log = nodes.logs["n1"]
    nodes.hold_calls = True
    nodes.nodes["n1"].handle_append_entries(append(count=1, commit=1))
    worker, nodes.held_calls = nodes.held_calls, []
    nodes.hold_calls = False
    nodes.time_out("n1")
    assert nodes.leaders() == ["n1"]

    def fail(_: int) -> None:
        raise StorageError("disk is busy")

    log.apply_committed = fail
    for call in worker:
        call()
    assert nodes.role("n1") == auction.NODE_ROLE_FOLLOWER


def test_reply_survives_when_no_thread_can_start() -> None:
    log, full = FakeReplication(), [True]

    def run(call) -> None:
        if full[0]:
            raise RuntimeError("can't start new thread")
        call()

    calls = BackgroundCalls()
    calls.run = run
    node = threaded_node(log, calls)
    assert node.handle_append_entries(append(count=2, commit=2)).match_index == 2
    assert log.progress().last_applied == 0
    full[0] = False
    node.handle_append_entries(append(2, commit=2))
    assert log.progress().last_applied == 2
