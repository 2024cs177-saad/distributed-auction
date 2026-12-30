"""submit returns a command's own applied result, or never claims that it succeeded."""

from concurrent.futures import Future, ThreadPoolExecutor
import math
import threading

import pytest

from proto import auction_pb2 as auction
from proto import cluster_pb2 as cluster
from src.contracts import LogProgress, StorageError
from tests.unit.fake_cluster import FakeCluster
from tests.unit.observers import BackgroundCalls
from tests.unit.real_time import SOON, RealTimeCluster, wait_until

OK = auction.RESULT_CODE_OK
NOT_LEADER = auction.RESULT_CODE_NOT_LEADER
NO_QUORUM = auction.RESULT_CODE_NO_QUORUM
RETRY = auction.RESULT_CODE_RETRY


def bid(name: str = "bid") -> auction.BidRequest:
    return auction.BidRequest(request_id=name, auction_id="a1", amount_lkr=100)


def submit_later(nodes: RealTimeCluster, command, seconds: float = 60.0) -> Future:
    """Submit to n1 in another thread, and return when the entry is in its log."""
    log = nodes.logs["n1"]
    last_index = log.progress().last_log_index
    pool = ThreadPoolExecutor(max_workers=1)
    answer = pool.submit(nodes.nodes["n1"].submit, command, deadline=nodes.time + seconds)
    wait_until(lambda: log.progress().last_log_index > last_index)
    return answer


@pytest.fixture
def nodes() -> RealTimeCluster:
    cluster_of_three = RealTimeCluster()
    cluster_of_three.time_out("n1")
    return cluster_of_three


@pytest.mark.parametrize(
    "command",
    [
        auction.CreateRequest(request_id="r1", auction_id="a1", item_name="Laptop"),
        bid("r1"),
        auction.CloseRequest(request_id="r1", auction_id="a1"),
    ],
    ids=["create", "bid", "close"],
)
def test_healthy_cluster_returns_the_stored_result(make_cluster, command) -> None:
    nodes = make_cluster()
    nodes.time_out("n1")
    result = nodes.nodes["n1"].submit(command, deadline=nodes.time + 1)
    assert result == nodes.logs["n1"].result_at(2)
    assert (result.code, result.request_id, result.committed_log_index) == (OK, "r1", 2)
    entry = nodes.logs["n2"].entries_from(2, limit=1)[0]
    assert getattr(entry, entry.WhichOneof("command")) == command


def test_business_refusal_is_returned_like_any_other_result(nodes) -> None:
    refusal = auction.ClientResult(code=auction.RESULT_CODE_BID_TOO_LOW, request_id="bid")
    nodes.logs["n1"].result_at = lambda index: refusal if index == 2 else None
    assert nodes.nodes["n1"].submit(bid(), deadline=nodes.time + 1) == refusal


def test_follower_names_the_leader(nodes) -> None:
    result = nodes.nodes["n2"].submit(bid(), deadline=nodes.time + 1)
    assert result == auction.ClientResult(
        code=NOT_LEADER, request_id="bid", known_leader_id="n1"
    )
    assert nodes.logs["n2"].progress().last_log_index == 1


def test_no_leader_hint_when_nobody_leads() -> None:
    nodes = RealTimeCluster()
    result = nodes.nodes["n2"].submit(bid(), deadline=nodes.time + 1)
    assert result == auction.ClientResult(code=NOT_LEADER, request_id="bid")


@pytest.mark.parametrize(
    "command",
    [None, cluster.NoOp(), cluster.LogEntry(), auction.BidRequest(), bid("  ")],
    ids=["nothing", "no-op", "log entry", "empty bid", "blank request ID"],
)
def test_malformed_command_is_a_caller_error(nodes, command) -> None:
    with pytest.raises(ValueError):
        nodes.nodes["n1"].submit(command, deadline=nodes.time + 1)
    assert nodes.logs["n1"].progress().last_log_index == 1


def test_deadlines_at_the_limits(nodes) -> None:
    node = nodes.nodes["n1"]
    assert node.submit(bid("late"), deadline=nodes.time).code == NO_QUORUM
    with pytest.raises(ValueError):
        node.submit(bid("nan"), deadline=math.nan)
    assert nodes.logs["n1"].progress().last_log_index == 1
    assert node.submit(bid("no limit"), deadline=math.inf).code == OK


def test_endless_deadline_can_wait(nodes) -> None:
    nodes.network.isolate("n1")
    answer = submit_later(nodes, bid(), seconds=math.inf)
    nodes.network.heal()
    nodes.nodes["n1"].on_timer(nodes.time + 1)
    assert answer.result(SOON).code == OK


def test_caller_may_change_its_command_while_it_waits(nodes) -> None:
    nodes.network.isolate("n1")
    command = bid("original")
    answer = submit_later(nodes, command)
    command.request_id, command.amount_lkr = "changed", 1
    nodes.network.heal()
    nodes.nodes["n1"].on_timer(nodes.time + 1)
    assert answer.result(SOON).request_id == "original"
    assert nodes.logs["n2"].entries_from(2, limit=1)[0].bid == bid("original")


def test_leader_without_a_majority_never_returns_ok(nodes) -> None:
    nodes.network.isolate("n1")
    result = nodes.nodes["n1"].submit(bid(), deadline=nodes.time + 0.05)
    assert result == auction.ClientResult(code=NO_QUORUM, request_id="bid")
    # The bid may still succeed later, which is why the client must keep its request ID.
    nodes.network.heal()
    nodes.nodes["n1"].on_timer(nodes.time + 1)
    assert nodes.logs["n1"].result_at(2).request_id == "bid"


def test_committed_but_not_applied_in_time_is_uncertain(nodes) -> None:
    go_on, log = threading.Event(), nodes.logs["n1"]
    apply_committed = log.apply_committed

    def slow_apply(index):
        assert go_on.wait(SOON)
        apply_committed(index)

    log.apply_committed = slow_apply
    calls = BackgroundCalls()
    nodes.nodes["n1"]._run_in_background = calls.run
    result = nodes.nodes["n1"].submit(bid(), deadline=nodes.time + 0.3)
    assert log.progress() == LogProgress(2, 1, 2, 1)
    go_on.set()
    calls.wait()
    assert result == auction.ClientResult(code=RETRY, request_id="bid")


def test_replaced_entry_does_not_return_the_result_of_the_other(nodes) -> None:
    nodes.network.isolate("n1")
    node = nodes.nodes["n1"]
    answer = submit_later(nodes, bid("mine"))
    nodes.time_out("n2")
    assert nodes.nodes["n2"].submit(bid("other"), deadline=nodes.time + 1).code == OK
    with node._lock:  # The waiting caller wakes up only after everything was replaced.
        nodes.network.heal()
        for _ in range(3):
            nodes.nodes["n2"].on_timer(nodes.time + 1)
        assert nodes.logs["n1"].progress().last_applied == 3
    assert nodes.logs["n1"].result_at(3).request_id == "other"
    assert answer.result(SOON) == auction.ClientResult(
        code=RETRY, request_id="mine", known_leader_id="n2"
    )


def test_replaced_entry_at_the_same_index_as_a_foreign_bid(nodes) -> None:
    """The new leader's bid is at exactly the index at which the caller waits."""
    nodes.network.isolate("n1")
    first = nodes.nodes["n1"].submit(bid("first"), deadline=nodes.time + 0.05)
    assert first.code == NO_QUORUM
    answer = submit_later(nodes, bid("mine"))  # Index 3.
    nodes.time_out("n2")  # The no-op of n2 gets index 2, and the other bid index 3.
    assert nodes.nodes["n2"].submit(bid("other"), deadline=nodes.time + 1).code == OK
    with nodes.nodes["n1"]._lock:
        nodes.network.heal()
        for _ in range(3):
            nodes.nodes["n2"].on_timer(nodes.time + 1)
        assert nodes.logs["n1"].result_at(3).request_id == "other"
    assert answer.result(SOON).code == RETRY


def test_lost_leadership_is_reported_long_before_the_deadline(nodes) -> None:
    nodes.network.isolate("n1")
    answer = submit_later(nodes, bid())
    nodes.nodes["n1"].handle_request_vote(cluster.RequestVoteRequest(term=5, candidate_id="n2"))
    assert answer.result(SOON) == auction.ClientResult(code=RETRY, request_id="bid")


def test_result_is_returned_if_it_was_applied_before_leadership_ended(nodes) -> None:
    nodes.network.isolate("n1")
    node = nodes.nodes["n1"]
    answer = submit_later(nodes, bid())
    with node._lock:  # The caller wakes up only after both things have happened.
        nodes.network.heal()
        node.on_timer(nodes.time + 1)
        assert nodes.logs["n1"].progress().last_applied == 2
        node.handle_request_vote(cluster.RequestVoteRequest(term=5, candidate_id="n2"))
    assert answer.result(SOON).code == OK


def test_leader_again_in_a_later_term_still_checks_the_entry(nodes) -> None:
    nodes.network.isolate("n1")
    node = nodes.nodes["n1"]
    assert node.submit(bid("first"), deadline=nodes.time + 0.05).code == NO_QUORUM
    answer = submit_later(nodes, bid("mine"))
    nodes.time_out("n2")
    assert nodes.nodes["n2"].submit(bid("other"), deadline=nodes.time + 1).code == OK
    with node._lock:  # The caller wakes up only when n1 leads again.
        nodes.network.heal()
        for _ in range(3):
            nodes.nodes["n2"].on_timer(nodes.time + 1)
        nodes.time_out("n1")
        assert nodes.leaders() == ["n1"]
        assert nodes.logs["n1"].result_at(3).request_id == "other"  # Where "mine" was.
    assert answer.result(SOON) == auction.ClientResult(code=RETRY, request_id="mine")


@pytest.mark.parametrize("broken", ["merge_entries", "result_at", "missing result"])
def test_disk_failure_is_uncertain_and_ends_leadership(nodes, broken) -> None:
    def fail(*_, **__):
        if broken == "missing result":
            return None
        raise StorageError("disk failure")

    setattr(nodes.logs["n1"], "result_at" if "result" in broken else broken, fail)
    result = nodes.nodes["n1"].submit(bid(), deadline=nodes.time + 60)
    assert result == auction.ClientResult(code=RETRY, request_id="bid")
    assert nodes.leaders() == []


def test_results_of_a_large_group_do_not_wait_for_the_last_one(nodes) -> None:
    """Applying is slow, so callers hear about it in rounds."""
    log = nodes.logs["n1"]
    apply_committed, rounds = log.apply_committed, []

    def count(index):
        rounds.append(index)
        apply_committed(index)

    nodes.network.isolate("n1")
    for number in range(25):
        code = nodes.nodes["n1"].submit(bid(f"{number}"), deadline=nodes.time + 0.002).code
        assert code == NO_QUORUM
    log.apply_committed = count
    last = log.progress().last_log_index
    nodes.network.heal()
    nodes.nodes["n1"].on_timer(nodes.time + 1)
    assert log.progress().last_applied == last
    assert rounds == [*range(11, last, 10), last]


def test_many_clients_at_once_each_get_their_own_result() -> None:
    nodes = RealTimeCluster()
    calls = BackgroundCalls()
    for node in nodes.nodes.values():
        node._run_in_background = calls.run
    nodes.time_out("n1")
    wait_until(lambda: nodes.leaders() == ["n1"])
    names = [f"bid-{number}" for number in range(150)]
    with ThreadPoolExecutor(max_workers=50) as pool:
        results = list(pool.map(
            lambda name: nodes.nodes["n1"].submit(bid(name), deadline=nodes.time + 30), names
        ))
    calls.wait()
    assert [(result.code, result.request_id) for result in results] == [(OK, n) for n in names]
    indexes = [result.committed_log_index for result in results]
    assert len(set(indexes)) == len(names)
    entries = nodes.logs["n1"].entries_from(1, limit=1000)
    assert [entries[index - 1].bid.request_id for index in indexes] == names


def takes(nodes: FakeCluster, method: str, seconds: float) -> None:
    """From now on, this method of n1's log needs so much time on the clock of the test."""
    log = nodes.logs["n1"]
    original = getattr(log, method)

    def slow(*args):
        nodes.time += seconds
        return original(*args)

    setattr(log, method, slow)


@pytest.mark.parametrize("slow", ["apply_committed", "result_at"])
@pytest.mark.parametrize(("seconds", "code"), [(0.05, OK), (0.1, RETRY), (0.15, RETRY)])
def test_result_after_the_deadline_is_not_returned(slow, seconds, code) -> None:
    nodes = FakeCluster()
    nodes.time_out("n1")
    takes(nodes, slow, seconds)
    start = nodes.time = 10.0
    late = nodes.nodes["n1"].submit(bid("mine"), deadline=start + 0.1)
    assert late.code == code
    assert late.HasField("committed_log_index") == (code == OK)
    assert nodes.leaders() == ["n1"]  # Being slow is not a storage failure.
    # The entry stays committed, with its own result for a retry with the same request ID.
    stored = nodes.logs["n1"].result_at(2)
    assert (stored.code, stored.request_id) == (OK, "mine")


def test_late_result_is_not_returned_after_leadership_ended_either() -> None:
    nodes = FakeCluster()
    nodes.time_out("n1")
    node, log = nodes.nodes["n1"], nodes.logs["n1"]
    apply_committed, term_at = log.apply_committed, log.term_at

    def apply_then_lose_leadership(index):
        apply_committed(index)
        node.handle_request_vote(cluster.RequestVoteRequest(term=5, candidate_id="n2"))
        takes(nodes, "term_at", 0.15)  # Checking what was really applied is slow.

    log.apply_committed = apply_then_lose_leadership
    nodes.time = 10.0
    result = node.submit(bid(), deadline=10.1)
    assert log.term_at is not term_at and nodes.time >= 10.1
    assert log.progress().last_applied == 2
    assert result == auction.ClientResult(code=RETRY, request_id="bid")
