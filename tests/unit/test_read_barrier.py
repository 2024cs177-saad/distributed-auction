"""A safe read needs proof that this node still leads and has applied everything."""

from concurrent.futures import Future, ThreadPoolExecutor
import inspect

import pytest

from proto import auction_pb2 as auction
from proto import cluster_pb2 as cluster
from src.contracts import Consensus, ReadBarrierResult, StorageError
from src.election import RaftConsensus
from tests.unit.fake_cluster import FakeCluster
from tests.unit.observers import BackgroundCalls
from tests.unit.real_time import SOON, RealTimeCluster, slow_first_save, wait_until

OK = auction.RESULT_CODE_OK
NOT_LEADER = auction.RESULT_CODE_NOT_LEADER
NO_QUORUM = auction.RESULT_CODE_NO_QUORUM
RETRY = auction.RESULT_CODE_RETRY


def bid(name: str = "bid") -> auction.BidRequest:
    return auction.BidRequest(request_id=name)


@pytest.fixture
def nodes() -> RealTimeCluster:
    cluster_of_three = RealTimeCluster()
    cluster_of_three.time_out("n1")
    return cluster_of_three


class Clients:
    """Clients of n1 in other threads."""

    def __init__(self, nodes: RealTimeCluster) -> None:
        self._nodes, self._node = nodes, nodes.nodes["n1"]
        self._pool = ThreadPoolExecutor(max_workers=32)

    def read(self) -> Future:
        return self._pool.submit(self._node.read_barrier, deadline=self._nodes.time + 60)

    def bid(self, name: str) -> Future:
        return self._pool.submit(self._node.submit, bid(name), deadline=self._nodes.time + 60)

    def wait_for_queue(self, length: int) -> None:
        wait_until(lambda: len(self._node._proposals) == length)

    def wait_for_log(self, last_index: int) -> None:
        log = self._nodes.logs["n1"]
        wait_until(lambda: log.progress().last_log_index == last_index)


def test_signatures_match_the_contract() -> None:
    for name, method in vars(Consensus).items():
        if not name.startswith("_"):
            assert inspect.signature(getattr(RaftConsensus, name)) == inspect.signature(method)


def test_every_read_adds_and_applies_a_new_no_op(make_cluster) -> None:
    nodes = make_cluster()
    nodes.time_out("n1")
    for index in (2, 3):
        result = nodes.nodes["n1"].read_barrier(deadline=nodes.time + 1)
        assert result == ReadBarrierResult(OK, applied_index=index)
        assert nodes.logs["n1"].progress().last_applied == index
        assert nodes.logs["n2"].entries_from(index, limit=1)[0].HasField("no_op")


def test_read_after_a_confirmed_bid_includes_that_bid(nodes) -> None:
    confirmed = nodes.nodes["n1"].submit(bid(), deadline=nodes.time + 1)
    result = nodes.nodes["n1"].read_barrier(deadline=nodes.time + 1)
    assert result.applied_index > confirmed.committed_log_index


def test_other_nodes_refuse_and_name_the_leader(nodes) -> None:
    result = nodes.nodes["n2"].read_barrier(deadline=nodes.time + 1)
    assert result == ReadBarrierResult(NOT_LEADER, known_leader_id="n1")
    nobody = RealTimeCluster().nodes["n1"].read_barrier(deadline=nodes.time + 1)
    assert nobody == ReadBarrierResult(NOT_LEADER)


def test_expired_deadline_adds_nothing(nodes) -> None:
    result = nodes.nodes["n1"].read_barrier(deadline=nodes.time)
    assert result == ReadBarrierResult(NO_QUORUM)
    assert nodes.logs["n1"].progress().last_log_index == 1


def test_old_leader_cannot_answer_a_read(nodes) -> None:
    nodes.network.isolate("n1")
    nodes.time_out("n2")
    assert nodes.nodes["n2"].submit(bid("newer"), deadline=nodes.time + 1).code == OK
    assert set(nodes.leaders()) == {"n1", "n2"}  # n1 does not know yet.
    result = nodes.nodes["n1"].read_barrier(deadline=nodes.time + 0.05)
    assert result == ReadBarrierResult(NO_QUORUM)
    assert nodes.nodes["n2"].read_barrier(deadline=nodes.time + 1).code == OK


def test_lost_leadership_is_reported_at_once(nodes) -> None:
    nodes.network.isolate("n1")
    clients = Clients(nodes)
    answer = clients.read()
    clients.wait_for_log(2)
    nodes.nodes["n1"].handle_request_vote(cluster.RequestVoteRequest(term=5, candidate_id="n2"))
    assert answer.result(SOON) == ReadBarrierResult(RETRY)


def test_no_op_of_another_leader_is_not_accepted(nodes) -> None:
    nodes.network.isolate("n1")
    clients = Clients(nodes)
    answer = clients.read()
    clients.wait_for_log(2)
    nodes.time_out("n2")
    with nodes.nodes["n1"]._lock:  # The caller wakes up after everything was replaced.
        nodes.network.heal()
        for _ in range(3):
            nodes.nodes["n2"].on_timer(nodes.time + 1)
        entry = nodes.logs["n1"].entries_from(2, limit=1)[0]
        assert (entry.term, entry.HasField("no_op")) == (2, True)
        assert nodes.logs["n1"].progress().last_applied == 2
    assert answer.result(SOON) == ReadBarrierResult(RETRY, known_leader_id="n2")


def test_waiting_reads_share_a_no_op_but_never_an_earlier_one(nodes) -> None:
    go_on, groups = slow_first_save(nodes)
    clients = Clients(nodes)
    first = clients.read()
    wait_until(lambda: groups == [1])
    reads, bids = [], []
    for number in range(5):  # They arrive in this order while the first no-op is saved.
        reads.append(clients.read())
        clients.wait_for_queue(2 * number + 1)
        bids.append(clients.bid(f"bid-{number}"))
        clients.wait_for_queue(2 * number + 2)
    go_on.set()
    assert first.result(SOON) == ReadBarrierResult(OK, applied_index=2)
    assert [read.result(SOON) for read in reads] == [ReadBarrierResult(OK, applied_index=3)] * 5
    assert [answer.result(SOON).committed_log_index for answer in bids] == [4, 5, 6, 7, 8]
    assert groups == [1, 6]


def test_waiting_reads_do_not_use_up_the_room_for_bids(nodes, monkeypatch) -> None:
    monkeypatch.setattr("src.election._MAX_UNAPPLIED_ENTRIES", 3)
    nodes.network.isolate("n1")
    go_on, groups = slow_first_save(nodes)
    clients = Clients(nodes)
    answers = [clients.bid("first")]
    wait_until(lambda: groups == [1])
    for number in range(4):
        answers.append(clients.read())
        clients.wait_for_queue(number + 1)
    answers.append(clients.bid("second"))
    clients.wait_for_queue(5)
    go_on.set()
    wait_until(lambda: groups == [1, 2])
    clients.wait_for_queue(0)
    nodes.network.heal()
    nodes.nodes["n1"].on_timer(nodes.time + 1)
    assert [answer.result(SOON).code for answer in answers] == [OK] * 6


@pytest.mark.parametrize("error", [StorageError("disk is full"), TypeError("a bug")])
def test_failed_save_fails_all_reads_that_share_it(nodes, error) -> None:
    def fail(*_):
        raise error

    go_on, groups = slow_first_save(nodes, fail)
    clients = Clients(nodes)
    first = clients.read()
    wait_until(lambda: groups == [1])
    reads = []
    for number in range(4):
        reads.append(clients.read())
        clients.wait_for_queue(number + 1)
    go_on.set()
    assert first.exception(SOON) is None
    results = [read.result(SOON).code for read in reads if read.exception(SOON) is None]
    assert results == [RETRY] * (4 if isinstance(error, StorageError) else 3)


def test_unreadable_log_after_waiting_is_uncertain(nodes) -> None:
    nodes.network.isolate("n1")
    clients = Clients(nodes)
    answer = clients.read()
    clients.wait_for_log(2)

    def fail():
        raise StorageError("cannot read")

    with nodes.nodes["n1"]._lock:
        nodes.nodes["n1"].handle_request_vote(
            cluster.RequestVoteRequest(term=5, candidate_id="n2")
        )
        nodes.logs["n1"].progress = fail
    assert answer.result(SOON) == ReadBarrierResult(RETRY)


def test_reads_among_many_bids_never_miss_a_confirmed_bid() -> None:
    nodes = RealTimeCluster()
    calls = BackgroundCalls()
    for node in nodes.nodes.values():
        node._run_in_background = calls.run
    nodes.time_out("n1")
    wait_until(lambda: nodes.leaders() == ["n1"])
    node, log, confirmed = nodes.nodes["n1"], nodes.logs["n1"], [0]

    def client(number: int) -> None:
        for turn in range(5):
            if number % 2:
                name = f"{number}-{turn}"
                result = node.submit(bid(name), deadline=nodes.time + 30)
                assert (result.code, result.request_id) == (OK, name)
                confirmed.append(result.committed_log_index)
            else:
                before = max(list(confirmed))
                result = node.read_barrier(deadline=nodes.time + 30)
                assert result.code == OK
                assert result.applied_index > before
                assert log.progress().last_applied >= result.applied_index

    with ThreadPoolExecutor(max_workers=40) as pool:
        for answer in [pool.submit(client, number) for number in range(40)]:
            answer.result(30)
    calls.wait()


@pytest.mark.parametrize(("seconds", "code"), [(0.05, OK), (0.1, RETRY), (0.15, RETRY)])
def test_proof_after_the_deadline_does_not_count(seconds, code) -> None:
    nodes = FakeCluster()
    nodes.time_out("n1")
    log = nodes.logs["n1"]
    apply_committed = log.apply_committed

    def slow_apply(index):
        nodes.time += seconds
        apply_committed(index)

    log.apply_committed = slow_apply
    nodes.time = 10.0
    result = nodes.nodes["n1"].read_barrier(deadline=10.1)
    assert result == ReadBarrierResult(code, applied_index=2 if code == OK else None)
    assert log.progress().last_applied == 2
    assert nodes.leaders() == ["n1"]
