"""A fake cluster for tests in which callers in other threads really wait."""

from concurrent.futures import Future, ThreadPoolExecutor
import threading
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


def slow_first_save(nodes: RealTimeCluster, outcome=None) -> tuple[threading.Event, list[int]]:
    """The first save of the leader waits for the event. Records the size of every group."""
    log, go_on, groups = nodes.logs["n1"], threading.Event(), []
    merge = log.merge_entries

    def merge_entries(prev_index, prev_term, entries):
        groups.append(len(entries))
        if len(groups) == 1:
            assert go_on.wait(SOON)
        if outcome is not None and len(groups) > 1:
            return outcome(merge, prev_index, prev_term, entries)
        return merge(prev_index, prev_term, entries)

    log.merge_entries = merge_entries
    return go_on, groups
