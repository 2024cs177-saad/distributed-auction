"""A cluster of real consensus objects connected by the fakes. For tests only."""

from collections.abc import Callable
from functools import partial

from proto import auction_pb2 as auction
from proto import cluster_pb2 as cluster
from src.contracts import LogicalClock, PeerTransport
from src.election import RaftConsensus
from tests.unit.fakes import (
    FakeFailureMonitor,
    FakeHardStateStore,
    FakeLogicalClock,
    FakeNetwork,
    FakePeerTransport,
    FakeReplication,
)


class FakeCluster:
    """Nodes n1, n2, ... with a clock that moves only when a test moves it.

    Peer calls run immediately, so results are the same on every run. While
    `hold_calls` is True they wait in `held_calls` until release_calls().
    """

    rpc_deadline = 0.2

    def __init__(self, size: int = 3) -> None:
        self.time = 0.0
        self.hold_calls = False
        self.held_calls: list[Callable[[], None]] = []
        self.network = FakeNetwork(clock=lambda: self.time)
        self.node_ids = [f"n{number}" for number in range(1, size + 1)]
        self.stores = {node_id: FakeHardStateStore() for node_id in self.node_ids}
        self.logs = {node_id: FakeReplication() for node_id in self.node_ids}
        self.monitors: dict[str, FakeFailureMonitor] = {}
        self.transports: dict[str, PeerTransport] = {}
        self.nodes: dict[str, RaftConsensus] = {}
        self._restarts = dict.fromkeys(self.node_ids, 0)
        for node_id in self.node_ids:
            self.restart(node_id)

    def restart(self, node_id: str) -> None:
        """Lose everything in memory; keep only the saved state and the log."""
        self._restarts[node_id] += 1
        self.monitors[node_id] = FakeFailureMonitor()
        self.transports[node_id] = self.make_transport(node_id)
        self.nodes[node_id] = RaftConsensus(
            node_id,
            [peer_id for peer_id in self.node_ids if peer_id != node_id],
            hard_state_store=self.stores[node_id],
            replication=self.logs[node_id],
            clock=self.make_clock(node_id),
            monitor=self.monitors[node_id],
            transport=self.transports[node_id],
            rpc_deadline=self.rpc_deadline,
            now=lambda: self.time,
            run_in_background=partial(self._run, node_id, self._restarts[node_id]),
        )
        self.network.add_node(node_id, self.nodes[node_id])

    def make_clock(self, node_id: str) -> LogicalClock:
        return FakeLogicalClock()

    def make_transport(self, node_id: str) -> PeerTransport:
        return FakePeerTransport(node_id, self.network)

    def _run(self, node_id: str, restart: int, call: Callable[[], None]) -> None:
        def run_unless_restarted() -> None:
            # A call that was not sent before a crash is lost with the old process.
            if self._restarts[node_id] == restart:
                call()

        if self.hold_calls:
            self.held_calls.append(run_unless_restarted)
        else:
            run_unless_restarted()

    def release_calls(self) -> None:
        """Deliver the held calls now; new calls run immediately again."""
        self.hold_calls = False
        calls, self.held_calls = self.held_calls, []
        for call in calls:
            call()

    def time_out(self, node_id: str) -> None:
        """Let this node's election timer run out."""
        self.monitors[node_id].expire()
        self.nodes[node_id].on_timer(self.time)

    def heartbeat(self, node_id: str) -> None:
        """Move time on by one heartbeat interval, then run this node's timer."""
        self.time += 0.1
        self.nodes[node_id].on_timer(self.time)

    def role(self, node_id: str) -> auction.NodeRole.ValueType:
        return self.nodes[node_id].status().role

    def term(self, node_id: str) -> int:
        return self.nodes[node_id].status().current_term

    def close(self) -> None:
        """Nothing to close here; clusters with real connections override this."""

    def leaders(self) -> list[str]:
        return [n for n in self.node_ids if self.role(n) == auction.NODE_ROLE_LEADER]


def save_as_leader(node: RaftConsensus, entry: cluster.LogEntry) -> int:
    """Save an entry like the leader does, but without its limit and without sending."""
    with node._lock:
        assert node._role == auction.NODE_ROLE_LEADER
        entry.log_index, entry.term = node._last_index + 1, node._term
        assert node._replication.merge_entries(node._last_index, node._term, [entry]).matched
        node._last_index += 1
        return entry.log_index
