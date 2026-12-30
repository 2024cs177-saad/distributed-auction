"""Record what happens in tests that use real threads. For tests only."""

from collections.abc import Callable
import threading

from proto import cluster_pb2 as cluster
from tests.unit.fakes import FakeReplication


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
            assert self._leaders, "no node ever became leader"
            assert all(len(nodes) == 1 for nodes in self._leaders.values()), self._leaders


class RecordedLog(FakeReplication):
    """Only a leader calls append_local, first of all with the no-op of its new term.

    Followers store copied entries through merge_entries, which is not recorded.
    """

    def __init__(self, node_id: str, record: LeadershipRecord) -> None:
        super().__init__()
        self._node_id, self._record = node_id, record

    def append_local(self, entry: cluster.LogEntry) -> None:
        super().append_local(entry)
        self._record.add(entry.term, self._node_id)


class BackgroundCalls:
    """Runs calls in threads, like the real nodes do, but can wait for all of them.

    Pass `run` to RaftConsensus as run_in_background. A call may start more calls.
    """

    def __init__(self) -> None:
        self._changed = threading.Condition()
        self._running = 0
        self._errors: list[Exception] = []

    def run(self, call: Callable[[], None]) -> None:
        with self._changed:
            self._running += 1
        threading.Thread(target=self._run_and_record, args=(call,), daemon=True).start()

    def _run_and_record(self, call: Callable[[], None]) -> None:
        try:
            call()
        except Exception as error:
            with self._changed:
                self._errors.append(error)
        finally:
            with self._changed:
                self._running -= 1
                self._changed.notify_all()

    def wait(self, timeout: float = 10.0) -> None:
        """Fail if a call is still running after the timeout, or if any call failed."""
        with self._changed:
            finished = self._changed.wait_for(lambda: self._running == 0, timeout)
            assert finished, f"{self._running} background calls still run after {timeout} s"
            if self._errors:
                raise AssertionError(
                    f"{len(self._errors)} background calls failed: {self._errors}"
                ) from self._errors[0]
