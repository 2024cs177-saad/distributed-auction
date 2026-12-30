"""The leader commits an entry once a majority has saved it, and never too early."""

import pytest

from proto import auction_pb2 as auction
from proto import cluster_pb2 as cluster
from src import election
from src.contracts import HardState, LogProgress, StorageError, TransportError
from src.election import RaftConsensus
from tests.unit.fake_cluster import FakeCluster, save_as_leader

FOLLOWER = auction.NODE_ROLE_FOLLOWER


def add_bid(leader: RaftConsensus, name: str = "bid") -> int:
    bid = auction.BidRequest(request_id=f"{name}-{leader._last_index + 1}")
    return save_as_leader(leader, cluster.LogEntry(bid=bid))


def committed(nodes: FakeCluster, node_id: str) -> int:
    return nodes.logs[node_id].progress().commit_index


def terms(nodes: FakeCluster, node_id: str) -> list[int]:
    return [entry.term for entry in nodes.logs[node_id].entries_from(1, limit=100)]


def test_new_leader_commits_and_applies_its_no_op(make_cluster) -> None:
    nodes = make_cluster()
    nodes.time_out("n1")
    assert nodes.logs["n1"].progress() == LogProgress(1, 1, 1, 1)
    nodes.heartbeat("n1")  # Followers learn about the commit from the next message.
    for follower in ("n2", "n3"):
        assert nodes.logs[follower].progress() == LogProgress(1, 1, 1, 1)


@pytest.mark.parametrize(
    ("size", "copies", "expected"),
    [(3, 1, False), (3, 2, True), (3, 3, True),
     (4, 2, False), (4, 3, True), (5, 2, False), (5, 3, True), (5, 5, True)],
)
def test_entry_is_committed_only_with_a_majority_of_all_nodes(
    make_cluster, size, copies, expected
) -> None:
    nodes = make_cluster(size)
    nodes.time_out("n1")
    nodes.heartbeat("n1")
    for down in nodes.node_ids[copies:]:
        nodes.network.isolate(down)
    index = add_bid(nodes.nodes["n1"])
    for _ in range(3):  # Repeated confirmations from one node count once.
        nodes.heartbeat("n1")
    assert committed(nodes, "n1") == (index if expected else 1)
    assert (nodes.logs["n1"].result_at(index) is not None) == expected
    # The others never learn a commit number that the leader does not have.
    assert max(committed(nodes, node_id) for node_id in nodes.node_ids) == committed(nodes, "n1")

    nodes.network.heal()
    for _ in range(2):
        nodes.heartbeat("n1")
    assert [committed(nodes, node_id) for node_id in nodes.node_ids] == [index] * size


def test_commit_uses_the_position_that_a_majority_has_reached() -> None:
    nodes = FakeCluster(5)
    nodes.time_out("n1")
    for behind in ("n5", "n4", "n3", "n2"):  # n5 stops first, so it has the least.
        nodes.network.isolate(behind)
        add_bid(nodes.nodes["n1"])
        nodes.heartbeat("n1")
    leader = nodes.nodes["n1"]
    assert leader._match_index == {"n2": 4, "n3": 3, "n4": 2, "n5": 1}
    assert nodes.logs["n1"].progress() == LogProgress(5, 1, 3, 3)


def test_entry_of_an_older_term_is_not_committed_by_counting_copies(monkeypatch) -> None:
    """Figure 8 of the Raft paper: a majority has the entry, but it can still be replaced."""
    monkeypatch.setattr(election, "_MAX_BATCH_ENTRIES", 1)
    nodes = FakeCluster(5)
    # n1 led term 2 and copied entry 1 to n2 only. n5 led term 3 and has another entry 1.
    old = cluster.LogEntry(log_index=1, term=2, bid=auction.BidRequest(request_id="old"))
    other = cluster.LogEntry(log_index=1, term=3, bid=auction.BidRequest(request_id="other"))
    for node_id, entry in (("n1", old), ("n2", old), ("n5", other)):
        nodes.logs[node_id].append_local(entry)
    for node_id in nodes.node_ids:
        nodes.stores[node_id].save_hard_state(HardState(3, None))
        nodes.restart(node_id)

    nodes.network.isolate("n5")
    transport = nodes.transports["n1"]
    send = transport.append_entries

    def lose_new_entries(peer_id, request, *, deadline):
        # Followers still refuse a message that does not match, so they get the old entry.
        would_save = nodes.logs[peer_id].matches_prefix(
            request.prev_log_index, request.prev_log_term
        )
        if would_save and any(entry.term == 4 for entry in request.entries):
            raise TransportError("lost")
        return send(peer_id, request, deadline=deadline)

    transport.append_entries = lose_new_entries
    nodes.time_out("n1")
    for _ in range(3):
        nodes.heartbeat("n1")
    assert nodes.leaders() == ["n1"]
    assert [terms(nodes, node_id) for node_id in nodes.node_ids] == [[2, 4], [2], [2], [2], [3]]
    assert [committed(nodes, node_id) for node_id in nodes.node_ids] == [0] * 5

    # n5 may still win, because its last entry is newer. Then it replaces the old one.
    nodes.network.heal()
    nodes.network.isolate("n1")
    nodes.time_out("n5")  # The others are still in the higher term 4.
    nodes.time_out("n5")
    assert "n5" in nodes.leaders()
    for _ in range(2):
        nodes.heartbeat("n5")
    assert terms(nodes, "n2") == terms(nodes, "n5") == [3, 5]
    assert committed(nodes, "n5") == 2


def test_older_entries_are_committed_with_the_first_one_of_the_new_term(make_cluster) -> None:
    nodes = make_cluster()
    nodes.time_out("n1")
    nodes.heartbeat("n1")
    nodes.network.block("n2", "n1")
    nodes.network.block("n3", "n1")
    for _ in range(3):
        add_bid(nodes.nodes["n1"])
    nodes.heartbeat("n1")  # Everyone saves them, but the leader never hears about it.
    assert [committed(nodes, node_id) for node_id in nodes.node_ids] == [1, 1, 1]
    nodes.network.isolate("n1")
    nodes.time_out("n2")
    assert terms(nodes, "n2") == [1, 1, 1, 1, 2]
    assert nodes.logs["n2"].progress() == LogProgress(5, 2, 5, 5)


def test_isolated_leader_commits_nothing_and_its_entries_are_replaced(make_cluster) -> None:
    nodes = make_cluster()
    nodes.time_out("n1")
    nodes.heartbeat("n1")
    nodes.network.isolate("n1")
    for _ in range(3):
        add_bid(nodes.nodes["n1"], name="lost")
        nodes.heartbeat("n1")
    assert committed(nodes, "n1") == 1

    nodes.time_out("n2")
    index = add_bid(nodes.nodes["n2"], name="kept")
    nodes.heartbeat("n2")
    assert committed(nodes, "n2") == index
    nodes.network.heal()
    nodes.heartbeat("n1")
    for _ in range(2):
        nodes.heartbeat("n2")
    assert terms(nodes, "n1") == terms(nodes, "n2") == terms(nodes, "n3") == [1, 2, 2]
    assert nodes.logs["n1"].result_at(index).request_id == f"kept-{index}"


def test_leader_that_cannot_save_the_commit_stops_leading() -> None:
    nodes = FakeCluster()
    nodes.time_out("n1")
    log = nodes.logs["n1"]
    advance_commit = log.advance_commit

    def fail(_: int) -> None:
        raise StorageError("disk is full")

    log.advance_commit = fail
    index = add_bid(nodes.nodes["n1"])
    nodes.heartbeat("n1")
    assert nodes.role("n1") == FOLLOWER
    assert log.progress() == LogProgress(index, 1, 1, 1)
    log.advance_commit = advance_commit
    nodes.time_out("n1")
    assert nodes.leaders() == ["n1"]
    assert log.progress() == LogProgress(index + 1, 2, index + 1, index + 1)


def test_leader_with_a_missing_entry_does_not_commit_it() -> None:
    nodes = FakeCluster()
    nodes.time_out("n1")
    log = nodes.logs["n1"]
    index = add_bid(nodes.nodes["n1"])
    transport = nodes.transports["n1"]
    send = transport.append_entries

    def lose_the_entry(peer_id, request, *, deadline):
        response = send(peer_id, request, deadline=deadline)
        log.lost_index = index
        return response

    transport.append_entries = lose_the_entry
    nodes.heartbeat("n1")
    assert nodes.role("n1") == FOLLOWER
    assert committed(nodes, "n1") == 1


def test_leader_applies_entries_that_waited_since_before_its_election() -> None:
    nodes = FakeCluster()
    nodes.time_out("n1")
    log = nodes.logs["n2"]
    apply_committed = log.apply_committed

    def fail(_: int) -> None:
        raise StorageError("disk is busy")

    log.apply_committed = fail
    nodes.heartbeat("n1")  # n2 commits entry 1, but cannot apply it.
    assert log.progress() == LogProgress(1, 1, 1, 0)
    log.apply_committed = apply_committed
    nodes.time_out("n2")
    assert log.progress() == LogProgress(2, 2, 2, 0)  # It waits a second before it retries.
    for _ in range(11):
        nodes.heartbeat("n2")
    assert nodes.leaders() == ["n2"]
    assert log.progress() == LogProgress(2, 2, 2, 2)


def test_leader_again_starts_from_its_log_and_not_from_old_numbers() -> None:
    nodes = FakeCluster()
    nodes.time_out("n1")
    nodes.heartbeat("n1")
    nodes.network.isolate("n1")
    for _ in range(4):
        add_bid(nodes.nodes["n1"], name="lost")  # Its log ends at 5 now.
    nodes.time_out("n2")
    add_bid(nodes.nodes["n2"], name="kept")
    nodes.heartbeat("n2")
    nodes.network.heal()
    for _ in range(3):
        nodes.heartbeat("n2")
    assert nodes.logs["n1"].progress() == LogProgress(3, 2, 3, 3)  # And at 3 again here.
    nodes.time_out("n1")
    assert nodes.leaders() == ["n1"]
    assert add_bid(nodes.nodes["n1"]) == 5
    nodes.heartbeat("n1")
    assert terms(nodes, "n1") == terms(nodes, "n2") == [1, 2, 2, 3, 3]
    assert nodes.logs["n1"].progress() == LogProgress(5, 3, 5, 5)


def test_leader_that_lost_an_entry_does_not_send_a_message_without_it() -> None:
    nodes = FakeCluster()
    nodes.time_out("n1")
    log = nodes.logs["n1"]
    add_bid(nodes.nodes["n1"])
    log.entries_from = lambda index, *, limit: ()
    nodes.heartbeat("n1")
    assert nodes.nodes["n1"].leader_id() is None
    assert nodes.logs["n2"].progress().last_log_index == 1


def test_new_leader_tells_followers_what_was_committed_before_its_term() -> None:
    nodes = FakeCluster()
    nodes.time_out("n1")
    nodes.heartbeat("n1")
    first_messages = []

    def record(peer_id, request, *, deadline):
        first_messages.append(request.leader_commit)
        raise TransportError("lost")

    nodes.transports["n2"].append_entries = record
    nodes.time_out("n2")
    assert nodes.role("n2") == auction.NODE_ROLE_LEADER
    assert set(first_messages) == {1}
