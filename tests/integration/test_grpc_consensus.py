"""Three nodes with real timers, threads and gRPC messages elect and replace leaders."""

import random
import threading
import time

import pytest

from proto import auction_pb2 as auction
from src.cluster_service import ClusterService
from src.contracts import StorageError
from src.election import RaftConsensus
from src.peer_transport import GrpcPeerTransport
from tests.unit.fakes import (
    FakeFailureMonitor,
    FakeHardStateStore,
    FakeLogicalClock,
)
from tests.unit.grpc_cluster import start_server
from tests.unit.observers import BackgroundCalls, LeadershipRecord, RecordedLog

NODE_IDS = ("n1", "n2", "n3")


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
        self._calls = BackgroundCalls()
        peers = [peer_id for peer_id in NODE_IDS if peer_id != node_id]
        self.transport = GrpcPeerTransport(
            {peer_id: nodes.addresses[peer_id] for peer_id in peers}, clock=clock
        )
        self.consensus = RaftConsensus(
            node_id, peers, hard_state_store=nodes.stores[node_id],
            replication=nodes.logs[node_id], clock=clock, monitor=TimedMonitor(),
            transport=self.transport, run_in_background=self._calls.run,
        )
        self.server, address = start_server(
            ClusterService(self.consensus, clock), nodes.addresses[node_id]
        )
        assert address == nodes.addresses[node_id]
        self._stopped = threading.Event()
        self._calls.run(self._loop)

    def _loop(self) -> None:
        while not self._stopped.wait(0.01):
            try:
                self.consensus.on_timer(time.monotonic())
            except StorageError:
                pass

    def stop(self) -> None:
        self._stopped.set()
        self.transport.close()
        self.server.stop(0).wait(timeout=5)
        # The old process must be gone before a new one uses the same saved state.
        self._calls.wait()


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

    def close(self) -> None:
        """Stop every node, even if stopping one of them reports a problem."""
        problems = []
        for node_id in list(self.running):
            try:
                self.stop(node_id)
            except AssertionError as error:
                problems.append(f"{node_id}: {error}")
        assert not problems, problems

    def wait_for_equal_logs(self, limit: float = 10.0) -> None:
        """Wait until every node has the same log and has applied all of it."""
        end = time.monotonic() + limit
        while time.monotonic() < end:
            logs = [log.entries_from(1, limit=10_000) for log in self.logs.values()]
            applied = [log.progress().last_applied for log in self.logs.values()]
            if logs[0] and logs.count(logs[0]) == len(logs) and set(applied) == {len(logs[0])}:
                return
            time.sleep(0.01)
        raise AssertionError(f"logs differ: {[len(log) for log in logs]}, applied: {applied}")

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
    nodes.close()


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
    live.wait_for_equal_logs()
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
