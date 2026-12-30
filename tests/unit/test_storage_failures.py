"""A node that cannot trust its saved state or its log must take no part in consensus."""

import threading

import pytest

from proto import auction_pb2 as auction
from proto import cluster_pb2 as cluster
from src.contracts import HardState, StorageError
from tests.unit.fake_cluster import FakeCluster

FOLLOWER = auction.NODE_ROLE_FOLLOWER


def vote_request(term: int, candidate: str = "n2") -> cluster.RequestVoteRequest:
    # The log position is high enough to be accepted by any node in these tests.
    return cluster.RequestVoteRequest(
        term=term, candidate_id=candidate, last_log_index=9, last_log_term=term
    )


def heartbeat(term: int, leader: str = "n2") -> cluster.AppendEntriesRequest:
    return cluster.AppendEntriesRequest(term=term, leader_id=leader)


def count_timer_resets(nodes: FakeCluster) -> list[int]:
    return [nodes.monitors[node_id].reset_count for node_id in ("n2", "n3")]


def make_role(nodes: FakeCluster, role: str) -> None:
    if role == "candidate":
        nodes.network.isolate("n1")
        nodes.time_out("n1")
        nodes.network.heal()
    elif role == "leader":
        nodes.time_out("n1")


def test_old_leader_stops_when_it_cannot_save_the_higher_term() -> None:
    nodes = FakeCluster()
    nodes.time_out("n1")
    nodes.network.isolate("n1")
    nodes.time_out("n2")
    nodes.network.heal()

    nodes.stores["n1"].fail_saves = True
    nodes.heartbeat("n1")  # The replies carry term 2, but it cannot be saved.
    assert nodes.leaders() == ["n2"]
    assert nodes.nodes["n1"].leader_id() is None

    resets = count_timer_resets(nodes)
    for _ in range(5):
        with pytest.raises(StorageError):
            nodes.heartbeat("n1")
        with pytest.raises(StorageError):
            nodes.time_out("n1")
    assert count_timer_resets(nodes) == resets  # No heartbeats and no elections.
    assert nodes.term("n2") == nodes.term("n3") == 2

    nodes.stores["n1"].fail_saves = False
    nodes.monitors["n1"].reset_election_deadline(nodes.time)
    nodes.heartbeat("n1")
    assert nodes.role("n1") == FOLLOWER
    assert nodes.stores["n1"].load_hard_state() == HardState(2, None)
    nodes.heartbeat("n2")
    assert nodes.nodes["n1"].leader_id() == "n2"


@pytest.mark.parametrize("role", ["follower", "candidate", "leader"])
@pytest.mark.parametrize("message", ["vote request", "heartbeat"])
def test_every_role_stops_until_the_disk_works(role, message) -> None:
    nodes = FakeCluster()
    make_role(nodes, role)
    node, store = nodes.nodes["n1"], nodes.stores["n1"]
    saved = store.load_hard_state()

    def deliver() -> bool:
        if message == "vote request":
            return node.handle_request_vote(vote_request(term=5)).vote_granted
        return node.handle_append_entries(heartbeat(term=5)).success

    store.fail_saves = True
    for _ in range(2):
        with pytest.raises(StorageError):
            deliver()
        assert node.status().role == FOLLOWER
        assert node.leader_id() is None
    # Not even a message from a known term is answered while the disk fails.
    with pytest.raises(StorageError):
        node.handle_append_entries(heartbeat(term=max(saved.term, 1)))
    assert store.load_hard_state() == saved

    store.fail_saves = False
    assert deliver()
    assert store.load_hard_state().term == 5


def test_failed_election_stops_the_node_without_asking_for_votes() -> None:
    nodes = FakeCluster()
    nodes.stores["n1"].fail_saves = True
    for _ in range(3):
        with pytest.raises(StorageError):
            nodes.time_out("n1")
    assert nodes.term("n2") == nodes.term("n3") == 0
    nodes.stores["n1"].fail_saves = False
    nodes.time_out("n1")
    assert nodes.leaders() == ["n1"]


def test_vote_that_reached_the_disk_despite_an_error_is_respected() -> None:
    nodes = FakeCluster()
    node, store = nodes.nodes["n1"], nodes.stores["n1"]
    save = store.save_hard_state

    def save_then_fail(state: HardState) -> None:
        save(state)
        if state.voted_for is not None:
            raise StorageError("saved, but the confirmation was lost")

    store.save_hard_state = save_then_fail
    with pytest.raises(StorageError):
        node.handle_request_vote(vote_request(term=1, candidate="n2"))
    store.save_hard_state = save
    assert not node.handle_request_vote(vote_request(term=1, candidate="n3")).vote_granted
    assert node.handle_request_vote(vote_request(term=1, candidate="n2")).vote_granted


class DelayedReplies:
    """n1 has sent a message to n2 and n3; a test decides when each reply arrives."""

    def __init__(self, kind: str, entries: int = 0) -> None:
        self.nodes = FakeCluster()
        self.node, self.store = self.nodes.nodes["n1"], self.nodes.stores["n1"]
        if entries:
            self.node.handle_append_entries(append(1, 0, *range(1, entries + 1)))
        self.kind = kind
        self.replies: dict[str, int] = {}
        if kind == "heartbeat":
            self.nodes.time_out("n1")
        self.nodes.hold_calls = True
        if kind == "vote":
            self.nodes.time_out("n1")
        else:
            self.nodes.heartbeat("n1")
        # Run the calls in threads that wait inside the transport, as real calls do.
        self.arrived = {peer_id: threading.Event() for peer_id in ("n2", "n3")}
        sent = {peer_id: threading.Event() for peer_id in ("n2", "n3")}

        def call(peer_id, request, *, deadline):
            sent[peer_id].set()
            assert self.arrived[peer_id].wait(timeout=5)
            if kind == "vote":
                return cluster.RequestVoteResponse(term=self.replies[peer_id])
            return cluster.AppendEntriesResponse(term=self.replies[peer_id], success=False)

        transport = self.nodes.transports["n1"]
        transport.request_vote = transport.append_entries = call
        self.threads = dict(zip(
            ("n2", "n3"),
            [threading.Thread(target=held, daemon=True) for held in self.nodes.held_calls],
        ))
        for peer_id, thread in self.threads.items():
            thread.start()
            assert sent[peer_id].wait(timeout=5)

    def arrive(self, peer_id: str, term: int) -> None:
        self.replies[peer_id] = term
        self.arrived[peer_id].set()
        self.threads[peer_id].join(timeout=5)
        assert not self.threads[peer_id].is_alive()


def check_late_reply_cannot_erase_higher_term(kind: str) -> None:
    late = DelayedReplies(kind)
    late.store.fail_saves = True
    late.arrive("n2", term=10)
    late.store.fail_saves = False
    late.arrive("n3", term=4)
    assert late.store.load_hard_state() == HardState(10, None)
    response = late.node.handle_request_vote(vote_request(term=5, candidate="n3"))
    assert response == cluster.RequestVoteResponse(term=10, vote_granted=False)


def test_delayed_vote_reply_cannot_erase_unsaved_higher_term() -> None:
    check_late_reply_cannot_erase_higher_term("vote")


def test_delayed_heartbeat_reply_cannot_erase_unsaved_higher_term() -> None:
    check_late_reply_cannot_erase_higher_term("heartbeat")


@pytest.mark.parametrize("kind", ["vote", "heartbeat"])
def test_even_higher_reply_during_storage_failure_is_preserved(kind) -> None:
    late = DelayedReplies(kind)
    late.store.fail_saves = True
    late.arrive("n2", term=10)
    late.arrive("n3", term=12)  # The disk still fails, so neither term is saved yet.
    late.store.fail_saves = False
    late.node.on_timer(late.nodes.time)
    assert late.store.load_hard_state() == HardState(12, None)


@pytest.mark.parametrize("message", [vote_request(term=12), heartbeat(term=12)])
def test_even_higher_request_during_storage_failure_is_preserved(message) -> None:
    nodes = FakeCluster()
    node, store = nodes.nodes["n1"], nodes.stores["n1"]
    store.fail_saves = True
    with pytest.raises(StorageError):
        node.handle_request_vote(vote_request(term=10))
    with pytest.raises(StorageError):
        if isinstance(message, cluster.RequestVoteRequest):
            node.handle_request_vote(message)
        else:
            node.handle_append_entries(message)
    store.fail_saves = False
    node.on_timer(nodes.time)
    assert store.load_hard_state() == HardState(12, None)


@pytest.mark.parametrize("kind", ["vote", "heartbeat"])
def test_recovery_preserves_vote_already_written_to_disk(kind) -> None:
    late = DelayedReplies(kind)
    save = late.store.save_hard_state

    def save_then_fail(state: HardState) -> None:
        save(state)
        if state.voted_for is not None:
            raise StorageError("saved, but the confirmation was lost")

    late.store.save_hard_state = save_then_fail
    with pytest.raises(StorageError):
        late.node.handle_request_vote(vote_request(term=10, candidate="n2"))
    late.store.save_hard_state = save
    late.arrive("n3", term=4)
    late.arrive("n2", term=4)
    assert late.store.load_hard_state() == HardState(10, "n2")
    assert not late.node.handle_request_vote(vote_request(term=10, candidate="n3")).vote_granted


# A log that cannot be read or written.


def append(term: int, prev: int, *indexes: int) -> cluster.AppendEntriesRequest:
    """Entries of term 1 from leader n2."""
    return cluster.AppendEntriesRequest(
        term=term, leader_id="n2", prev_log_index=prev, prev_log_term=min(prev, 1),
        entries=[
            cluster.LogEntry(log_index=index, term=1, logical_clock=1, no_op=cluster.NoOp())
            for index in indexes
        ],
    )


@pytest.mark.parametrize(
    "finds_the_gap",
    [append(1, 2, 3), append(1, 1, 2, 3)],
    ids=["entry before", "entry inside"],
)
def test_log_with_a_missing_entry_is_never_confirmed_after_it_is_found(finds_the_gap) -> None:
    nodes = FakeCluster()
    node, log, monitor = nodes.nodes["n1"], nodes.logs["n1"], nodes.monitors["n1"]
    assert node.handle_append_entries(append(1, 0, 1, 2, 3)).match_index == 3
    log.lost_index = 2
    with pytest.raises(StorageError):
        node.handle_append_entries(finds_the_gap)

    resets = monitor.reset_count
    for _ in range(3):
        with pytest.raises(StorageError):
            node.handle_append_entries(append(1, 3))  # Matches entry 3, but 2 is missing.
        with pytest.raises(StorageError):
            node.handle_request_vote(vote_request(term=2))
        with pytest.raises(StorageError):
            nodes.time_out("n1")
        assert node.leader_id() is None
    assert monitor.reset_count == resets
    # It moved to the term it saw, but voted neither for n2 nor for itself.
    assert nodes.stores["n1"].load_hard_state() == HardState(2, None)
    assert nodes.term("n2") == nodes.term("n3") == 0  # It asked nobody for a vote.

    log.lost_index = None
    assert node.handle_append_entries(append(2, 3)).match_index == 3


def test_missing_entry_is_found_anywhere_in_a_long_log() -> None:
    nodes = FakeCluster()
    node, log = nodes.nodes["n1"], nodes.logs["n1"]
    node.handle_append_entries(append(1, 0, *range(1, 901)))
    for lost in (1, 200, 201, 555, 899):
        log.lost_index = lost
        with pytest.raises(StorageError):
            node.handle_append_entries(append(1, lost - 1, lost))
        with pytest.raises(StorageError):
            node.handle_append_entries(append(1, 900))
        log.lost_index = None
        assert node.handle_append_entries(append(1, 900)).match_index == 900


def test_short_log_problem_does_not_stop_the_node_for_good() -> None:
    nodes = FakeCluster()
    node, log = nodes.nodes["n1"], nodes.logs["n1"]
    merge = log.merge_entries

    def fail(*_):
        raise StorageError("disk is busy")

    log.merge_entries = fail
    with pytest.raises(StorageError):
        node.handle_append_entries(append(1, 0, 1))
    log.merge_entries = merge
    assert node.handle_append_entries(append(1, 0, 1)).match_index == 1
    assert node.leader_id() == "n2"


def test_leader_with_a_missing_entry_stops_leading() -> None:
    nodes = FakeCluster()
    nodes.time_out("n1")
    nodes.logs["n1"].append_local(
        cluster.LogEntry(log_index=2, term=1, logical_clock=1, no_op=cluster.NoOp())
    )
    nodes.time_out("n1")
    nodes.nodes["n1"]._next_index = {"n2": 2, "n3": 2}
    nodes.logs["n1"].lost_index = 1
    resets = count_timer_resets(nodes)
    nodes.heartbeat("n1")  # Finds the gap while it builds the messages.
    assert nodes.role("n1") == FOLLOWER
    for _ in range(3):
        with pytest.raises(StorageError):
            nodes.heartbeat("n1")
    assert nodes.role("n1") == FOLLOWER
    assert count_timer_resets(nodes) == resets
    nodes.time_out("n2")
    assert nodes.leaders() == ["n2"]


def test_candidate_that_cannot_write_its_log_does_not_lead() -> None:
    nodes = FakeCluster()
    log = nodes.logs["n1"]
    append_local = log.append_local

    def fail(_):
        raise StorageError("disk is full")

    log.append_local = fail
    nodes.time_out("n1")
    assert nodes.leaders() == []
    log.append_local = append_local
    nodes.time_out("n1")
    assert nodes.leaders() == ["n1"]


# Terms seen while the log is damaged.


def damage_log(node, log, *, term: int = 1) -> None:
    """Remove entry 2 of 3 and let the node find out, so that it stops."""
    log.lost_index = 2
    with pytest.raises(StorageError):
        node.handle_append_entries(append(term, 2, 3))


def node_with_damaged_log():
    nodes = FakeCluster()
    node, log = nodes.nodes["n1"], nodes.logs["n1"]
    node.handle_append_entries(append(1, 0, 1, 2, 3))
    damage_log(node, log)
    return nodes, node, nodes.stores["n1"], log


def send(node, kind: str, term: int) -> None:
    """The node must refuse to answer, whatever the message is."""
    with pytest.raises(StorageError):
        if kind == "vote":
            node.handle_request_vote(vote_request(term))
        else:
            node.handle_append_entries(heartbeat(term))


def check_older_terms_are_refused(node, term: int) -> None:
    for older in (term - 5, term - 1):
        response = node.handle_request_vote(vote_request(older, candidate="n3"))
        assert response == cluster.RequestVoteResponse(term=term, vote_granted=False)
        response = node.handle_append_entries(heartbeat(older, leader="n3"))
        assert response == cluster.AppendEntriesResponse(term=term, success=False)


@pytest.mark.parametrize("kind", ["vote", "heartbeat"])
def test_higher_request_term_is_kept_while_the_log_is_damaged(kind) -> None:
    nodes, node, store, log = node_with_damaged_log()
    resets = nodes.monitors["n1"].reset_count
    send(node, kind, term=10)
    assert store.load_hard_state() == HardState(10, None)  # Not a vote, only the term.
    assert node.leader_id() is None
    assert nodes.monitors["n1"].reset_count == resets
    log.lost_index = None
    check_older_terms_are_refused(node, 10)


@pytest.mark.parametrize("kind", ["vote", "heartbeat"])
def test_highest_of_many_terms_is_kept_while_the_log_is_damaged(kind) -> None:
    _, node, store, log = node_with_damaged_log()
    for seen, expected in ((10, 10), (12, 12), (11, 12), (4, 12), (15, 15), (1, 15)):
        send(node, kind, seen)
        assert store.load_hard_state() == HardState(expected, None)
    log.lost_index = None
    check_older_terms_are_refused(node, 15)


@pytest.mark.parametrize("kind", ["vote", "heartbeat"])
def test_higher_reply_term_is_kept_while_the_log_is_damaged(kind) -> None:
    late = DelayedReplies(kind, entries=3)
    log = late.nodes.logs["n1"]
    damage_log(late.node, log, term=3)
    late.arrive("n2", term=10)
    assert late.store.load_hard_state() == HardState(10, None)
    late.arrive("n3", term=4)
    assert late.store.load_hard_state() == HardState(10, None)
    log.lost_index = None
    check_older_terms_are_refused(late.node, 10)


@pytest.mark.parametrize("repaired_first", ["disk", "log"])
@pytest.mark.parametrize("kind", ["vote", "heartbeat"])
def test_highest_term_survives_when_disk_and_log_fail_together(kind, repaired_first) -> None:
    _, node, store, log = node_with_damaged_log()
    store.fail_saves = True
    for term in (10, 12, 11):
        send(node, kind, term)
    assert store.load_hard_state().term == 1  # Nothing could be saved yet.

    if repaired_first == "disk":
        store.fail_saves = False
    else:
        log.lost_index = None
    send(node, kind, term=4)  # One of the two problems still stops the node.
    store.fail_saves, log.lost_index = False, None
    check_older_terms_are_refused(node, 12)
    assert store.load_hard_state() == HardState(12, None)


@pytest.mark.parametrize("kind", ["vote", "heartbeat"])
def test_vote_on_disk_is_kept_while_the_log_is_damaged(kind) -> None:
    nodes = FakeCluster()
    node, store, log = nodes.nodes["n1"], nodes.stores["n1"], nodes.logs["n1"]
    node.handle_append_entries(append(1, 0, 1, 2, 3))
    assert node.handle_request_vote(vote_request(10, candidate="n2")).vote_granted
    damage_log(node, log, term=10)
    for term in (10, 4):
        send(node, kind, term)
        assert store.load_hard_state() == HardState(10, "n2")
    log.lost_index = None
    assert not node.handle_request_vote(vote_request(10, candidate="n3")).vote_granted
    assert node.handle_request_vote(vote_request(10, candidate="n2")).vote_granted


def test_malformed_message_cannot_raise_the_term_while_the_log_is_damaged() -> None:
    _, node, store, _ = node_with_damaged_log()
    with pytest.raises(ValueError):
        node.handle_request_vote(vote_request(10, candidate="stranger"))
    with pytest.raises(ValueError):
        node.handle_append_entries(heartbeat(10, leader="stranger"))
    assert store.load_hard_state() == HardState(1, None)
