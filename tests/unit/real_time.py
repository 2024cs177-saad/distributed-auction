"""A fake cluster for tests in which callers in other threads really wait."""

from concurrent.futures import Future, ThreadPoolExecutor
import time

from proto import cluster_pb2 as cluster
from tests.unit.fake_cluster import FakeCluster

SOON = 5.0  # Callers with a much later deadline must have their answer by then.


class RealTimeCluster(FakeCluster):
    """Uses the real clock instead of one that a test moves."""

    rpc_deadline = 5.0

    @property
    def time(self) -> float:
        return time.monotonic()

    @time.setter
    def time(self, _: float) -> None:
        pass


class Callers:
    """Many clients that propose at the same time."""

    def __init__(self, nodes: RealTimeCluster, node_id: str) -> None:
        self._nodes, self._node = nodes, nodes.nodes[node_id]
        self._pool = ThreadPoolExecutor(max_workers=64)

    def propose(self, entry: cluster.LogEntry, seconds: float = 60.0) -> Future:
        deadline = self._nodes.time + seconds
        return self._pool.submit(self._node._propose, entry, deadline=deadline)

    def queue(self, entry: cluster.LogEntry, seconds: float = 60.0) -> Future:
        """Like propose, but returns only when the entry waits in the queue."""
        answer = self.propose(entry, seconds)
        wait_until(
            lambda: answer.done()
            or any(p.entry is entry for p in list(self._node._proposals))
        )
        return answer


def wait_until(condition) -> None:
    end = time.monotonic() + SOON
    while not condition():
        assert time.monotonic() < end, "took too long"
        time.sleep(0.001)
