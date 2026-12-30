"""Waiting entries are saved together, with a limit, and every caller gets an answer."""

import pytest

from proto import auction_pb2 as auction
from proto import cluster_pb2 as cluster
from src import election
from src.contracts import LogProgress, StorageError
from tests.unit.fake_cluster import FakeCluster
from tests.unit.real_time import (
    SOON,
    Callers,
    RealTimeCluster,
    slow_first_save,
    wait_until,
)

OK = auction.RESULT_CODE_OK
NOT_LEADER = auction.RESULT_CODE_NOT_LEADER
NO_QUORUM = auction.RESULT_CODE_NO_QUORUM
RETRY = auction.RESULT_CODE_RETRY
LIMIT = election._MAX_UNAPPLIED_ENTRIES


def bid(name: str = "bid") -> cluster.LogEntry:
    return cluster.LogEntry(bid=auction.BidRequest(request_id=name))


@pytest.fixture
def nodes() -> RealTimeCluster:
    cluster_of_three = RealTimeCluster()
    cluster_of_three.time_out("n1")
    assert cluster_of_three.logs["n1"].progress() == LogProgress(1, 1, 1, 1)
    return cluster_of_three


def fill_up(nodes: RealTimeCluster) -> None:
    """Cut the leader off and add entries until there is no room."""
    nodes.network.isolate("n1")
    for number in range(LIMIT):
        entry = bid(f"full-{number}")
        assert nodes.nodes["n1"]._propose(entry, deadline=nodes.time + 60) == OK


def test_entry_is_saved_and_sent_without_waiting_for_a_heartbeat(make_cluster) -> None:
    nodes = make_cluster()
    nodes.time_out("n1")
    entry = bid()
    assert nodes.nodes["n1"]._propose(entry, deadline=nodes.time + 1) == OK
    assert (entry.log_index, entry.term) == (2, 1)
    assert entry.logical_clock > 0
    for log in nodes.logs.values():
        assert log.entries_from(2, limit=10) == (entry,)
    assert nodes.logs["n1"].progress() == LogProgress(2, 1, 2, 2)


@pytest.mark.parametrize("role", ["follower", "candidate"])
def test_only_a_leader_adds_entries(role) -> None:
    nodes = FakeCluster()
    if role == "candidate":
        nodes.network.isolate("n1")
        nodes.time_out("n1")
    node = nodes.nodes["n1"]
    assert node._propose(bid(), deadline=nodes.time + 1) == NOT_LEADER
    assert nodes.logs["n1"].progress().last_log_index == 0
    assert node._proposals == []


def test_expired_deadline_adds_nothing(nodes) -> None:
    node = nodes.nodes["n1"]
    assert node._propose(bid(), deadline=nodes.time) == NO_QUORUM
    assert nodes.logs["n1"].progress().last_log_index == 1
    assert node._proposals == []


@pytest.mark.parametrize(
    "entry",
    [
        cluster.LogEntry(),
        bid(""),
        bid("  "),
        cluster.LogEntry(close=auction.CloseRequest(auction_id="a")),
        bid("x" * election._MAX_COMMAND_BYTES),
        cluster.LogEntry(no_op=cluster.NoOp.FromString(b"\x08\x01")),
    ],
    ids=["no command", "no request ID", "blank request ID", "close", "too large", "no-op"],
)
def test_bad_entry_is_refused_before_it_joins_a_group(nodes, entry) -> None:
    with pytest.raises(ValueError):
        nodes.nodes["n1"]._propose(entry, deadline=nodes.time + 1)
    assert nodes.logs["n1"].progress().last_log_index == 1
    assert nodes.nodes["n1"]._proposals == []
    assert nodes.leaders() == ["n1"]


def test_entries_that_arrive_during_a_save_are_saved_together(nodes) -> None:
    nodes.network.isolate("n1")  # Nothing is committed, which would also wake callers.
    go_on, groups = slow_first_save(nodes)
    callers = Callers(nodes, "n1")
    entries = [bid(f"bid-{number}") for number in range(21)]
    answers = [callers.propose(entries[0])]
    wait_until(lambda: groups == [1])
    answers += [callers.queue(entry) for entry in entries[1:]]
    go_on.set()
    assert [answer.result(SOON) for answer in answers] == [OK] * 21
    assert groups == [1, 20]
    assert [entry.log_index for entry in entries] == list(range(2, 23))  # In order of arrival.
    assert nodes.logs["n1"].entries_from(2, limit=100) == tuple(entries)
    assert nodes.nodes["n1"]._proposals == []


@pytest.mark.parametrize("written", [False, True])
def test_failed_save_is_uncertain_for_the_whole_group(nodes, written) -> None:
    def fail(merge, *args):
        if written:
            merge(*args)
        raise StorageError("disk is full")

    go_on, groups = slow_first_save(nodes, fail)
    callers = Callers(nodes, "n1")
    answers = [callers.propose(bid("first"))]
    wait_until(lambda: groups == [1])
    answers += [callers.queue(bid(f"bid-{number}")) for number in range(5)]
    go_on.set()
    assert [answer.result(SOON) for answer in answers] == [OK] + [RETRY] * 5
    assert nodes.leaders() == []
    assert nodes.nodes["n1"]._proposals == []


def test_unexpected_error_leaves_nobody_waiting(nodes) -> None:
    def fail(*_):
        raise TypeError("a bug")

    go_on, groups = slow_first_save(nodes, fail)
    callers = Callers(nodes, "n1")
    answers = [callers.propose(bid("first"))]
    wait_until(lambda: groups == [1])
    answers += [callers.queue(bid(f"bid-{number}")) for number in range(3)]
    go_on.set()
    assert answers[0].result(SOON) == OK
    assert isinstance(answers[1].exception(SOON), TypeError)  # The caller that did the save.
    assert [answer.result(SOON) for answer in answers[2:]] == [RETRY] * 2


def test_unreadable_log_gives_an_answer_at_once(nodes) -> None:
    def fail():
        raise StorageError("cannot read")

    nodes.logs["n1"].progress = fail  # The entry is saved, but cannot be applied.
    result = nodes.nodes["n1"].submit(bid().bid, deadline=nodes.time + 60)
    assert result.code == RETRY
    assert nodes.nodes["n1"].leader_id() is None


def test_leader_does_not_read_its_position_from_the_disk_for_every_entry(nodes) -> None:
    """These reads happened while the lock was held, and delayed the heartbeats."""
    nodes.network.isolate("n1")
    log, reads = nodes.logs["n1"], []
    progress = log.progress

    def count():
        reads.append(1)
        return progress()

    log.progress = count
    callers = Callers(nodes, "n1")
    assert [callers.propose(bid(f"{n}")).result(SOON) for n in range(5)] == [OK] * 5
    nodes.nodes["n1"].on_timer(nodes.time + 1)
    assert reads == []
    assert progress().last_log_index == 6


def test_no_entry_is_added_while_too_many_are_unapplied(nodes) -> None:
    fill_up(nodes)
    late = Callers(nodes, "n1").propose(bid("late"), seconds=0.05)
    assert late.result(SOON) == NO_QUORUM
    assert nodes.logs["n1"].progress() == LogProgress(1 + LIMIT, 1, 1, 1)


def test_waiting_entries_are_added_when_others_were_applied(nodes) -> None:
    fill_up(nodes)
    callers = Callers(nodes, "n1")
    gives_up = callers.queue(bid("gives up"), seconds=0.3)  # It is the first in the queue.
    answers = [callers.queue(bid(f"bid-{number}")) for number in range(5)]
    assert gives_up.result(SOON) == NO_QUORUM
    assert not any(answer.done() for answer in answers)
    nodes.network.heal()
    nodes.nodes["n1"].on_timer(nodes.time + 1)
    assert [answer.result(SOON) for answer in answers] == [OK] * 5
    wait_until(lambda: nodes.logs["n1"].progress().last_applied == 1 + LIMIT + 5)
    ids = [entry.bid.request_id for entry in nodes.logs["n1"].entries_from(2, limit=100)]
    assert ids[LIMIT:] == [f"bid-{number}" for number in range(5)]


def test_expired_entry_is_not_added_with_the_others(nodes) -> None:
    node = nodes.nodes["n1"]
    expired = election._Proposal(bid("expired"), deadline=nodes.time)  # Its caller sleeps.
    node._proposals.append(expired)
    answer = Callers(nodes, "n1").queue(bid("valid"))
    assert not answer.done()  # It waits for its turn, although there is room.
    with node._lock:
        assert node._add_proposals(nodes.time)
    assert answer.result(SOON) == OK
    assert expired.code is None
    assert [e.bid.request_id for e in nodes.logs["n1"].entries_from(2, limit=9)] == ["valid"]


def test_next_caller_takes_over_when_the_first_one_gives_up(nodes) -> None:
    node = nodes.nodes["n1"]
    expired = election._Proposal(bid("expired"), deadline=nodes.time)
    node._proposals.append(expired)
    answer = Callers(nodes, "n1").queue(bid("next"))
    with pytest.raises(TimeoutError):
        answer.result(0.05)
    with node._lock:
        node._give_up(expired, NO_QUORUM)
    assert answer.result(SOON) == OK


def test_waiting_callers_hear_at_once_that_leadership_ended(nodes) -> None:
    fill_up(nodes)
    callers = Callers(nodes, "n1")
    answers = [callers.queue(bid(f"bid-{number}")) for number in range(5)]
    # Only the higher term arrives. No entries are applied, which would also wake callers.
    nodes.nodes["n1"].handle_request_vote(cluster.RequestVoteRequest(term=5, candidate_id="n2"))
    assert [answer.result(SOON) for answer in answers] == [NOT_LEADER] * 5
    assert nodes.nodes["n1"]._proposals == []


def test_new_entries_do_not_start_a_second_call_to_a_busy_follower() -> None:
    nodes = FakeCluster()
    nodes.time_out("n1")
    nodes.hold_calls = True
    for number in range(3):
        assert nodes.nodes["n1"]._propose(bid(f"{number}"), deadline=nodes.time + 1) == OK
    assert len(nodes.held_calls) == 2  # One per follower.
    nodes.release_calls()
    assert nodes.logs["n1"].progress() == LogProgress(4, 1, 4, 4)
