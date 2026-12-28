"""A node that cannot save its term or vote must take no part in consensus."""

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
