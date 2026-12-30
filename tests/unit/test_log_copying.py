"""The leader copies its log: every follower separately, one message at a time."""

import sys
import threading

import pytest

from proto import auction_pb2 as auction
from proto import cluster_pb2 as cluster
from src import election
from src.contracts import HardState, TransportError
from src.election import RaftConsensus
from tests.unit.fake_cluster import FakeCluster, save_as_leader
from tests.unit.fakes import (
    FakeFailureMonitor,
    FakeHardStateStore,
    FakeLogicalClock,
    FakeReplication,
)
from tests.unit.observers import BackgroundCalls

LEADER = auction.NODE_ROLE_LEADER
FOLLOWER = auction.NODE_ROLE_FOLLOWER


def add_entries(leader: RaftConsensus, count: int, *, size: int = 1) -> None:
    for number in range(count):
        bid = auction.BidRequest(request_id=f"{leader._term}-{number}-".ljust(size, "x"))
        save_as_leader(leader, cluster.LogEntry(bid=bid))


def whole_log(nodes: FakeCluster, node_id: str) -> tuple[cluster.LogEntry, ...]:
    return nodes.logs[node_id].entries_from(1, limit=10_000)


def record_requests(nodes: FakeCluster, node_id: str, to: str) -> list:
    """Collect the AppendEntries requests that a node sends to one follower."""
    transport, requests = nodes.transports[node_id], []
    send = transport.append_entries

    def record(peer_id, request, *, deadline):
        if peer_id == to:
            requests.append(request)
        return send(peer_id, request, deadline=deadline)

    transport.append_entries = record
    return requests


def test_new_leader_copies_its_no_op_at_once(make_cluster) -> None:
    nodes = make_cluster()
    nodes.time_out("n1")
    assert len(whole_log(nodes, "n1")) == 1
    assert whole_log(nodes, "n2") == whole_log(nodes, "n3") == whole_log(nodes, "n1")


def test_follower_that_was_cut_off_catches_up_in_batches(make_cluster) -> None:
    nodes = make_cluster()
    nodes.time_out("n1")
    nodes.network.isolate("n3")
    add_entries(nodes.nodes["n1"], 250)
    nodes.heartbeat("n1")
    assert whole_log(nodes, "n2") == whole_log(nodes, "n1")
    assert len(whole_log(nodes, "n3")) == 1

    nodes.network.heal()
    requests = record_requests(nodes, "n1", to="n3")
    nodes.heartbeat("n1")  # One interval is enough, however many batches it takes.
    assert whole_log(nodes, "n3") == whole_log(nodes, "n1")
    assert [len(request.entries) for request in requests] == [100, 100, 50]


def test_new_leader_finds_where_the_logs_differ_and_replaces_the_rest(make_cluster) -> None:
    nodes = make_cluster()
    nodes.time_out("n1")
    add_entries(nodes.nodes["n1"], 2)
    nodes.heartbeat("n1")  # All three logs hold entries 1 to 3.
    nodes.network.isolate("n1")
    add_entries(nodes.nodes["n1"], 4)  # Only on the old leader, so never committed.
    nodes.time_out("n2")
    add_entries(nodes.nodes["n2"], 6)
    nodes.heartbeat("n2")

    nodes.network.heal()
    nodes.time_out("n3")  # Its last entry has a newer term, so it may lead.
    assert nodes.leaders() == ["n3"]
    assert whole_log(nodes, "n1") == whole_log(nodes, "n2") == whole_log(nodes, "n3")
    assert [entry.term for entry in whole_log(nodes, "n1")] == [1] * 3 + [2] * 7 + [3]


def test_no_entries_are_sent_until_the_logs_match(make_cluster) -> None:
    nodes = make_cluster()
    nodes.network.isolate("n3")
    nodes.time_out("n1")
    add_entries(nodes.nodes["n1"], 3)
    nodes.heartbeat("n1")
    nodes.time_out("n2")  # n2 does not know what n3 has.
    requests = record_requests(nodes, "n2", to="n3")
    nodes.network.heal()
    nodes.heartbeat("n2")
    assert whole_log(nodes, "n3") == whole_log(nodes, "n2")
    assert len(requests[0].entries) == 1  # It first tries its newest entry.
    assert all(not request.entries for request in requests[1:-1])
    assert (requests[-1].prev_log_index, len(requests[-1].entries)) == (0, 5)


@pytest.mark.parametrize("shared", [1, 2, 137, 298, 299, 300])
def test_new_leader_finds_the_match_in_a_long_log_with_few_messages(shared) -> None:
    nodes = FakeCluster()
    nodes.network.isolate("n3")
    for index in range(1, 301):
        nodes.logs["n1"].append_local(
            cluster.LogEntry(log_index=index, term=1, no_op=cluster.NoOp())
        )
    nodes.logs["n3"].merge_entries(0, 0, nodes.logs["n1"].entries_from(1, limit=shared))
    for node_id in ("n1", "n3"):
        nodes.stores[node_id].save_hard_state(HardState(1, None))
        nodes.restart(node_id)
    nodes.time_out("n1")
    assert nodes.leaders() == ["n1"]
    requests = record_requests(nodes, "n1", to="n3")
    nodes.network.heal()
    nodes.heartbeat("n1")
    assert whole_log(nodes, "n3") == whole_log(nodes, "n1")
    assert len(requests) <= 15  # One step at a time would need up to 300.


@pytest.mark.parametrize("lost", [("n1", "n2"), ("n2", "n1")], ids=["request", "reply"])
def test_lost_message_changes_nothing_and_is_sent_again(make_cluster, lost) -> None:
    nodes = make_cluster()
    nodes.time_out("n1")
    leader = nodes.nodes["n1"]
    add_entries(nodes.nodes["n1"], 2)
    nodes.network.block(*lost)
    requests = record_requests(nodes, "n1", to="n2")
    for _ in range(3):
        nodes.heartbeat("n1")
        assert (leader._match_index["n2"], leader._next_index["n2"]) == (1, 2)
    # The same entries again, but only once per interval.
    assert [(r.prev_log_index, len(r.entries)) for r in requests] == [(1, 2)] * 3
    assert requests[0].entries == requests[1].entries == requests[2].entries
    nodes.network.heal()
    nodes.heartbeat("n1")
    assert (leader._match_index["n2"], leader._next_index["n2"]) == (3, 4)
    assert whole_log(nodes, "n2") == whole_log(nodes, "n1")


def reply(term: int = 1, match: int | None = None) -> cluster.AppendEntriesResponse:
    return cluster.AppendEntriesResponse(
        term=term, success=match is not None, match_index=match
    )


def test_late_or_repeated_replies_never_move_a_follower_back() -> None:
    nodes = FakeCluster()
    nodes.time_out("n1")
    leader = nodes.nodes["n1"]
    requests = record_requests(nodes, "n1", to="n2")
    nodes.heartbeat("n1")
    add_entries(nodes.nodes["n1"], 4)
    nodes.heartbeat("n1")
    old, new = requests
    leader._senders["n2"] = sender = object()
    for request, response in [
        (old, reply(match=1)), (new, reply(match=5)), (old, reply(match=1)),
        (old, reply()), (new, reply()),
    ]:
        leader._handle_append_response("n2", sender, request, response)
        assert (leader._match_index["n2"], leader._next_index["n2"]) == (5, 6)
        leader._senders["n2"] = sender  # A refusal ends the worker.


def test_replies_from_an_earlier_leadership_do_not_count() -> None:
    nodes = FakeCluster()
    nodes.time_out("n1")
    leader = nodes.nodes["n1"]
    add_entries(nodes.nodes["n1"], 3)
    transport, late = nodes.transports["n1"], []
    send = transport.append_entries

    def lead_again_before_the_reply(peer_id, request, *, deadline):
        response = send(peer_id, request, deadline=deadline)
        if not late:
            late.append(peer_id)
            leader.handle_request_vote(cluster.RequestVoteRequest(
                term=2, candidate_id="n3", last_log_index=9, last_log_term=2
            ))
            nodes.network.isolate("n2")
            nodes.time_out("n1")  # Leader again, now in term 3.
        return response

    transport.append_entries = lead_again_before_the_reply
    nodes.heartbeat("n1")
    assert late == ["n2"]
    assert (nodes.role("n1"), nodes.term("n1")) == (LEADER, 3)
    assert leader._match_index == {"n2": 0, "n3": 5}


def test_finished_worker_does_not_release_its_successor() -> None:
    nodes = FakeCluster()
    nodes.hold_calls = True
    nodes.time_out("n1")
    votes, nodes.held_calls = nodes.held_calls, []
    votes[0]()
    old_workers, nodes.held_calls = nodes.held_calls, []
    assert nodes.leaders() == ["n1"]
    leader = nodes.nodes["n1"]
    leader.handle_request_vote(cluster.RequestVoteRequest(term=2, candidate_id="n3"))
    nodes.time_out("n1")
    votes, nodes.held_calls = nodes.held_calls, []
    votes[0]()
    current = dict(leader._senders)
    assert set(current) == {"n2", "n3"}
    for worker in old_workers:
        worker()
    assert leader._senders == current


def test_reply_with_a_higher_term_ends_leadership_and_sending(make_cluster) -> None:
    nodes = make_cluster()
    nodes.time_out("n1")
    add_entries(nodes.nodes["n1"], 250)
    transport, sent = nodes.transports["n1"], []

    def answer_with_term_7(peer_id, request, *, deadline):
        sent.append(peer_id)
        return reply(term=7)

    transport.append_entries = answer_with_term_7
    nodes.heartbeat("n1")
    assert (nodes.role("n1"), nodes.term("n1")) == (FOLLOWER, 7)
    assert sent == ["n2"]  # n3 was still waiting for its turn.


@pytest.mark.parametrize("confirmed", [0, 1])
def test_impossible_refusal_is_not_repeated_in_a_loop(confirmed) -> None:
    nodes = FakeCluster()
    if not confirmed:
        nodes.network.block("n2", "n1")  # The vote of n3 is enough.
    nodes.time_out("n1")
    leader = nodes.nodes["n1"]
    assert leader._match_index["n2"] == confirmed
    asked = []

    def refuse(peer_id, request, *, deadline):
        asked.append((peer_id, request.prev_log_index))
        return reply()

    nodes.transports["n1"].append_entries = refuse
    for beat in range(1, 4):
        nodes.heartbeat("n1")
        assert asked.count(("n2", confirmed)) == beat
        assert leader._next_index["n2"] == confirmed + 1
    assert nodes.leaders() == ["n1"]


def test_batches_are_limited_by_size_but_a_large_entry_is_still_sent(monkeypatch) -> None:
    monkeypatch.setattr(election, "_MAX_BATCH_BYTES", 1000)
    nodes = FakeCluster()
    nodes.time_out("n1")
    add_entries(nodes.nodes["n1"], 5, size=400)
    add_entries(nodes.nodes["n1"], 1, size=5000)
    add_entries(nodes.nodes["n1"], 1, size=400)
    requests = record_requests(nodes, "n1", to="n2")
    nodes.heartbeat("n1")
    assert [len(request.entries) for request in requests] == [2, 2, 1, 1, 1]
    assert whole_log(nodes, "n2") == whole_log(nodes, "n1")


def test_unexpected_error_does_not_leave_a_follower_busy() -> None:
    nodes = FakeCluster()
    nodes.time_out("n1")
    transport = nodes.transports["n1"]
    send = transport.append_entries

    def fail(peer_id, request, *, deadline):
        raise KeyError(peer_id)

    transport.append_entries = fail
    with pytest.raises(KeyError):  # In a real node this ends only the worker's thread.
        nodes.heartbeat("n1")
    transport.append_entries = send
    add_entries(nodes.nodes["n1"], 1)
    for _ in range(2):
        nodes.nodes["n1"]._senders.pop("n3", None)  # Its worker never ran in this test.
        nodes.heartbeat("n1")
    assert whole_log(nodes, "n2") == whole_log(nodes, "n1")


class SlowFollower:
    """n2 answers only when the test allows it; n3 answers at once."""

    def __init__(self) -> None:
        self.arrived, self.release = threading.Event(), threading.Event()
        self.lock = threading.Lock()
        self.running = {"n2": 0, "n3": 0}
        self.most_running = {"n2": 0, "n3": 0}
        self.received = {"n2": 0, "n3": 0}

    def request_vote(self, peer_id, request, *, deadline):
        return cluster.RequestVoteResponse(term=request.term, vote_granted=True)

    def append_entries(self, peer_id, request, *, deadline):
        with self.lock:
            self.running[peer_id] += 1
            self.most_running[peer_id] = max(self.most_running[peer_id], self.running[peer_id])
        if peer_id == "n2":
            self.arrived.set()
            assert self.release.wait(timeout=10)
        match = request.prev_log_index + len(request.entries)
        with self.lock:
            self.running[peer_id] -= 1
            self.received[peer_id] = max(self.received[peer_id], match)
        return reply(match=match)


def threaded_leader(transport, run_in_background) -> RaftConsensus:
    monitor = FakeFailureMonitor()
    node = RaftConsensus(
        "n1", ["n2", "n3"], hard_state_store=FakeHardStateStore(), replication=FakeReplication(),
        clock=FakeLogicalClock(), monitor=monitor, transport=transport,
        now=lambda: 0.0, run_in_background=run_in_background,
    )
    monitor.expire()
    node.on_timer(0.0)
    return node


def test_slow_follower_gets_one_message_at_a_time_and_delays_nobody() -> None:
    transport, calls = SlowFollower(), BackgroundCalls()
    node = threaded_leader(transport, calls.run)
    try:
        assert transport.arrived.wait(timeout=5)
        for beat in range(1, 21):
            add_entries(node, 1)
            node.on_timer(beat * 0.1)
        limit = threading.Event()
        for _ in range(500):  # n3 must finish while n2 still has not answered.
            if transport.received["n3"] == 21:
                break
            limit.wait(0.01)
        assert transport.received == {"n2": 0, "n3": 21}
        assert node.status().role == LEADER
    finally:
        transport.release.set()
    calls.wait()
    # The entries added meanwhile follow at once, without waiting for a heartbeat.
    assert transport.received == {"n2": 21, "n3": 21}
    assert transport.most_running == {"n2": 1, "n3": 1}
    assert node._senders == {}


def test_sending_starts_again_when_a_thread_was_not_available() -> None:
    transport, tasks, full = SlowFollower(), [], [False]
    transport.release.set()

    def run(task) -> None:
        if full[0]:
            raise RuntimeError("can't start new thread")
        tasks.append(task)

    node = threaded_leader(transport, run)
    full[0] = True
    tasks.pop(0)()  # Wins the election, but cannot start any worker.
    assert node.status().role == LEADER
    assert node._senders == {}
    full[0] = False
    node.on_timer(1.0)
    for task in tasks[-2:]:
        task()
    assert transport.received == {"n2": 1, "n3": 1}


def test_transport_errors_are_not_mistaken_for_a_different_log() -> None:
    nodes = FakeCluster()
    nodes.time_out("n1")
    add_entries(nodes.nodes["n1"], 3)

    def fail(peer_id, request, *, deadline):
        raise TransportError("INTERNAL: the follower could not save")

    nodes.transports["n1"].append_entries = fail
    for _ in range(3):
        nodes.heartbeat("n1")
    assert nodes.nodes["n1"]._next_index == {"n2": 2, "n3": 2}
    assert nodes.nodes["n1"]._searching == {}


def test_slow_disk_reads_of_a_sender_do_not_block_the_timer() -> None:
    nodes = FakeCluster()
    nodes.time_out("n1")
    leader, log = nodes.nodes["n1"], nodes.logs["n1"]
    reading, go_on = threading.Event(), threading.Event()
    term_at = log.term_at

    def slow_term_at(index):
        if threading.current_thread() is sender:
            reading.set()
            assert go_on.wait(5)
        return term_at(index)

    log.term_at = slow_term_at
    nodes.hold_calls = True
    nodes.heartbeat("n1")
    sender = threading.Thread(target=nodes.held_calls.pop())
    sender.start()
    assert reading.wait(5)
    timer = threading.Thread(target=leader.on_timer, args=(nodes.time,))
    timer.start()
    timer.join(5)
    blocked = timer.is_alive()
    go_on.set()
    sender.join(5)
    assert not blocked


def test_entry_that_arrives_while_its_sender_is_busy_is_not_overlooked() -> None:
    nodes = FakeCluster()
    nodes.time_out("n1")
    leader = nodes.nodes["n1"]
    entry = cluster.LogEntry(bid=auction.BidRequest(request_id="late"))
    start_applying = leader._start_applying

    def new_entry_first():
        # The heartbeat was answered, but its sender has not looked for more entries yet.
        leader._start_applying = start_applying
        assert set(leader._senders) == {"n2", "n3"}
        leader._propose(entry, deadline=nodes.time + 1)
        start_applying()

    leader._start_applying = new_entry_first
    nodes.heartbeat("n1")
    assert leader._start_applying == start_applying
    for node_id in ("n2", "n3"):
        assert whole_log(nodes, node_id)[-1] == entry  # Without another heartbeat.


def test_entry_that_arrives_just_after_a_sender_finished_gets_a_new_sender() -> None:
    nodes = FakeCluster()
    nodes.time_out("n1")
    leader = nodes.nodes["n1"]
    entry = cluster.LogEntry(bid=auction.BidRequest(request_id="late"))
    next_append = leader._next_append

    def new_entry_afterwards(*args, **kwargs):
        request = next_append(*args, **kwargs)
        if request is None:  # Nothing left to send, but the worker still runs.
            leader._next_append = next_append
            leader._propose(entry, deadline=nodes.time + 1)
        return request

    leader._next_append = new_entry_afterwards
    nodes.heartbeat("n1")
    assert leader._next_append == next_append
    for node_id in ("n2", "n3"):
        assert whole_log(nodes, node_id)[-1] == entry  # Without another heartbeat.


@pytest.mark.parametrize("next_index", [2, 6])
def test_leader_that_is_replaced_during_a_read_sends_nothing(next_index) -> None:
    """Its log may be shorter now, which must not look like a damaged log either."""
    nodes = FakeCluster()
    nodes.time_out("n1")
    nodes.heartbeat("n1")
    nodes.network.isolate("n1")
    add_entries(nodes.nodes["n1"], 5)
    nodes.time_out("n2")
    nodes.network.heal()
    leader, log = nodes.nodes["n1"], nodes.logs["n1"]
    leader._next_index = {"n2": next_index, "n3": next_index}
    requests = [record_requests(nodes, "n1", to=peer_id) for peer_id in ("n2", "n3")]
    term_at = log.term_at

    def replaced_before_reading(index):
        if sys._getframe(1).f_code.co_name == "_next_append":
            log.term_at = term_at
            nodes.heartbeat("n2")  # Replaces the five entries of n1.
        return term_at(index)

    log.term_at = replaced_before_reading
    nodes.heartbeat("n1")
    assert log.term_at == term_at
    assert requests == [[], []]
    assert nodes.leaders() == ["n2"]
    assert whole_log(nodes, "n1") == whole_log(nodes, "n2")
    assert not leader._log_failed
