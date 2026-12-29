"""Three nodes with real timers, threads and gRPC messages elect and replace leaders."""

import random
import threading
import time

import pytest

from proto import auction_pb2 as auction
from proto import cluster_pb2 as cluster
from src.cluster_service import ClusterService
from src.contracts import StorageError
from src.election import RaftConsensus
from src.peer_transport import GrpcPeerTransport
from tests.unit.fakes import (
    FakeFailureMonitor,
    FakeHardStateStore,
    FakeLogicalClock,
    FakeReplication,
)
from tests.unit.grpc_cluster import start_server

NODE_IDS = ("n1", "n2", "n3")


class LeadershipRecord:
    """Remembers which nodes led each term, including leaders that were soon replaced."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._leaders: dict[int, set[str]] = {}

    def add(self, term: int, node_id: str) -> None:
        with self._lock:
            self._leaders.setdefault(term, set()).add(node_id)

    def check_one_leader_per_term(self) -> None:
        with self._lock:
            assert self._leaders
            assert all(len(nodes) == 1 for nodes in self._leaders.values()), self._leaders


class RecordedLog(FakeReplication):
    """Only a leader calls append_local, first of all with the no-op of its new term."""

    def __init__(self, node_id: str, record: LeadershipRecord) -> None:
        super().__init__()
        self._node_id, self._record = node_id, record

    def append_local(self, entry: cluster.LogEntry) -> None:
        super().append_local(entry)
        self._record.add(entry.term, self._node_id)


class TimedMonitor(FakeFailureMonitor):
    """Runs out after a random time, like the real failure monitor."""

    def __init__(self) -> None:
        super().__init__()
        self._deadline = 0.0

    def reset_election_deadline(self, now: float) -> None:
        self._deadline = now + random.uniform(0.5, 0.9)

    def election_timeout_expired(self, now: float) -> bool:
        return now >= self._deadline


class RunningNode:
    """What node.py will do later: a server and a timer loop around consensus."""

    def __init__(self, node_id: str, nodes: "LiveCluster") -> None:
        clock = FakeLogicalClock()
        peers = [peer_id for peer_id in NODE_IDS if peer_id != node_id]
        self.transport = GrpcPeerTransport(
            {peer_id: nodes.addresses[peer_id] for peer_id in peers}, clock=clock
        )
        self.consensus = RaftConsensus(
            node_id, peers, hard_state_store=nodes.stores[node_id],
            replication=nodes.logs[node_id], clock=clock, monitor=TimedMonitor(),
            transport=self.transport,
        )
        self.server, address = start_server(
            ClusterService(self.consensus, clock), nodes.addresses[node_id]
        )
        assert address == nodes.addresses[node_id]
        self._stopped = threading.Event()
        self._thread = threading.Thread(target=self._loop, daemon=True)
        self._thread.start()

    def _loop(self) -> None:
        while not self._stopped.wait(0.01):
            try:
                self.consensus.on_timer(time.monotonic())
            except StorageError:
                pass

    def stop(self) -> None:
        self._stopped.set()
        self._thread.join(timeout=5)
        self.transport.close()
        self.server.stop(0).wait(timeout=5)


class LiveCluster:
    def __init__(self) -> None:
        self.stores = {node_id: FakeHardStateStore() for node_id in NODE_IDS}
        self.leadership = LeadershipRecord()
        self.logs = {node_id: RecordedLog(node_id, self.leadership) for node_id in NODE_IDS}
        self.addresses = {}
        for node_id in NODE_IDS:  # Reserve a free port for each node.
            server, self.addresses[node_id] = start_server(ClusterService(None, None))
            server.stop(0).wait(timeout=5)
        self.running: dict[str, RunningNode] = {}
        for node_id in NODE_IDS:
            self.start(node_id)

    def start(self, node_id: str) -> None:
        self.running[node_id] = RunningNode(node_id, self)

    def stop(self, node_id: str) -> None:
        self.running.pop(node_id).stop()

    def wait_for_agreement(self, limit: float = 10.0) -> tuple[str, int]:
        """Wait until all running nodes follow one leader; return it with its term."""
        end = time.monotonic() + limit
        while time.monotonic() < end:
            states = [node.consensus.status() for node in self.running.values()]
            leaders = [s.node_id for s in states if s.role == auction.NODE_ROLE_LEADER]
            views = {(s.current_term, s.known_leader_id) for s in states}
            if len(leaders) == 1 and len(views) == 1:
                return leaders[0], states[0].current_term
            time.sleep(0.01)
        raise AssertionError(f"no agreement: {states}")


@pytest.fixture
def live():
    nodes = LiveCluster()
    yield nodes
    for node_id in list(nodes.running):
        nodes.stop(node_id)


def test_leader_stays_and_is_replaced_after_a_crash(live) -> None:
    leader, term = live.wait_for_agreement()
    time.sleep(1.5)  # Longer than any election timeout.
    assert live.wait_for_agreement() == (leader, term)

    live.stop(leader)
    new_leader, new_term = live.wait_for_agreement()
    assert new_leader != leader
    assert new_term > term

    live.start(leader)  # Same address, same saved state.
    _, final_term = live.wait_for_agreement()
    assert final_term >= new_term
    live.leadership.check_one_leader_per_term()


def test_no_leader_without_a_majority_until_a_node_returns(live) -> None:
    leader, _ = live.wait_for_agreement()
    follower = next(node_id for node_id in NODE_IDS if node_id != leader)
    live.stop(leader)
    live.stop(follower)
    (last,) = live.running.values()
    time.sleep(2)
    assert last.consensus.status().role != auction.NODE_ROLE_LEADER
    live.start(follower)
    live.wait_for_agreement()
    live.leadership.check_one_leader_per_term()


def test_two_leaders_in_one_term_are_noticed_even_with_equal_clocks() -> None:
    record = LeadershipRecord()
    entry = cluster.LogEntry(log_index=1, term=4, logical_clock=5, no_op=cluster.NoOp())
    RecordedLog("n1", record).append_local(entry)
    record.check_one_leader_per_term()
    RecordedLog("n2", record).append_local(entry)
    with pytest.raises(AssertionError):
        record.check_one_leader_per_term()
