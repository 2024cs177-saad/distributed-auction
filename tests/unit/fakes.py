"""In-memory stand-ins for the parts consensus depends on. For tests only.

Each fake follows docs/INTERFACES.md, so consensus code that works here should
need no change when the real classes replace them. Extra methods and attributes
that are not in src/contracts.py exist only so tests can control the fakes.
"""

import math
import threading
import time
from collections.abc import Callable
from datetime import datetime, timedelta, timezone
from typing import Sequence

from proto import auction_pb2 as auction
from proto import cluster_pb2 as cluster
from src.contracts import (
    Consensus,
    FailureSnapshot,
    HardState,
    LogProgress,
    MergeResult,
    StorageError,
    TransportError,
)


class FakeHardStateStore:
    """Keeps the term and vote. Reuse one instance to simulate a node restart."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._state = HardState(term=0, voted_for=None)
        self.fail_saves = False  # Set to True to simulate a broken disk.

    def load_hard_state(self) -> HardState:
        with self._lock:
            return self._state

    def save_hard_state(self, state: HardState) -> None:
        with self._lock:
            if self.fail_saves:
                raise StorageError("simulated hard state save failure")
            if state.term < 0 or state.voted_for == "":
                raise ValueError(f"invalid hard state: {state}")
            if state.term < self._state.term:
                raise ValueError(f"term cannot go back: {self._state} -> {state}")
            if (
                state.term == self._state.term
                and self._state.voted_for is not None
                and state.voted_for != self._state.voted_for
            ):
                raise ValueError(f"vote cannot change in a term: {self._state} -> {state}")
            self._state = state


class FakeLogicalClock:
    """Lamport clock starting at zero."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._value = 0
        self._offset = timedelta()

    def tick(self) -> int:
        with self._lock:
            self._value += 1
            return self._value

    def update(self, remote_clock: int) -> int:
        if remote_clock < 0:
            raise ValueError("remote_clock must not be negative")
        with self._lock:
            self._value = max(self._value, remote_clock) + 1
            return self._value

    def value(self) -> int:
        with self._lock:
            return self._value

    def simulated_wall_time(self) -> datetime:
        with self._lock:
            return datetime.now(timezone.utc) + self._offset

    def set_physical_offset_ms(self, offset_ms: int) -> None:
        with self._lock:
            self._offset = timedelta(milliseconds=offset_ms)


class FakeFailureMonitor:
    """Election time runs out only when a test calls expire(), never by itself."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._expired = False
        self._leader_contact: float | None = None
        self._peer_contacts: dict[str, float] = {}
        self._suspected: tuple[str, ...] = ()
        self.reset_count = 0  # Lets tests check when the timer was restarted.

    def expire(self) -> None:
        """Test control: the election timeout is over until the next reset."""
        with self._lock:
            self._expired = True

    def set_suspected(self, *peer_ids: str) -> None:
        """Test control: choose which peers look down."""
        with self._lock:
            self._suspected = peer_ids

    def reset_election_deadline(self, now: float) -> None:
        with self._lock:
            self._expired = False
            self.reset_count += 1

    def election_timeout_expired(self, now: float) -> bool:
        with self._lock:
            return self._expired

    def record_peer_contact(self, peer_id: str, now: float) -> None:
        with self._lock:
            self._peer_contacts[peer_id] = now

    def record_leader_contact(self, leader_id: str, now: float) -> None:
        with self._lock:
            self._leader_contact = now
            self._peer_contacts[leader_id] = now

    def suspected_peers(self, now: float) -> tuple[str, ...]:
        with self._lock:
            return self._suspected

    def snapshot(self, now: float) -> FailureSnapshot:
        with self._lock:
            return FailureSnapshot(
                election_deadline=now if self._expired else math.inf,
                last_leader_contact=self._leader_contact,
                last_peer_contacts=tuple(sorted(self._peer_contacts.items())),
                suspected_peers=self._suspected,
            )


class FakeReplication:
    """A Python list as the log; the entry with log index i is at position i - 1.

    Applying a mutation records an OK result without running auction rules.
    auction_snapshot and recorded_request are left out: only the auction
    service calls them, never consensus.

    Set `lost_index` to damage the log: that entry is gone, but later ones remain.
    Like the real storage, this is only noticed by calls that need the entry.
    """

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._log: list[cluster.LogEntry] = []
        self._commit_index = 0
        self._last_applied = 0
        self._results: dict[int, auction.ClientResult] = {}
        self.lost_index: int | None = None

    def progress(self) -> LogProgress:
        with self._lock:
            return LogProgress(
                last_log_index=len(self._log),
                last_log_term=self._log[-1].term if self._log else 0,
                commit_index=self._commit_index,
                last_applied=self._last_applied,
            )

    def term_at(self, index: int) -> int | None:
        _require(index >= 0, "index must not be negative")
        with self._lock:
            if index == 0:
                return 0
            if index == self.lost_index:
                return None
            return self._log[index - 1].term if index <= len(self._log) else None

    def entries_from(self, index: int, *, limit: int) -> tuple[cluster.LogEntry, ...]:
        _require(index >= 1, "index must be at least 1")
        _require(limit >= 1, "limit must be at least 1")
        with self._lock:
            self._check_not_lost(index, index + limit - 1)
            return tuple(_copy(entry) for entry in self._log[index - 1 : index - 1 + limit])

    def _check_not_lost(self, first: int, last: int) -> None:
        if self.lost_index is not None and first <= self.lost_index <= last:
            raise StorageError(f"gap in the log at index {self.lost_index}")

    def append_local(self, entry: cluster.LogEntry) -> None:
        with self._lock:
            last = self.progress()
            _check_batch(last.last_log_index, last.last_log_term, [entry])
            self._log.append(_copy(entry))

    def matches_prefix(self, index: int, term: int) -> bool:
        _require(term >= 0, "term must not be negative")
        return self.term_at(index) == term

    def merge_entries(
        self, prev_index: int, prev_term: int, entries: Sequence[cluster.LogEntry]
    ) -> MergeResult:
        _require(prev_index >= 0 and prev_term >= 0, "prefix must not be negative")
        _require((prev_index == 0) == (prev_term == 0), "index 0 and term 0 go together")
        _check_batch(prev_index, prev_term, entries)
        with self._lock:
            self._check_not_lost(prev_index, prev_index + len(entries))
            if not self.matches_prefix(prev_index, prev_term):
                return MergeResult(matched=False, match_index=None)
            for position, entry in enumerate(entries, start=prev_index):
                if position < len(self._log):
                    stored = self._log[position]
                    if stored == entry:
                        continue
                    if stored.term == entry.term:
                        raise StorageError(f"different entries at {entry.log_index} in one term")
                    if entry.log_index <= self._commit_index:
                        raise StorageError(f"entry {entry.log_index} is already committed")
                # First new or conflicting entry: replace everything from here on.
                self._log[position:] = [_copy(new) for new in entries[position - prev_index :]]
                break
            return MergeResult(matched=True, match_index=prev_index + len(entries))

    def advance_commit(self, through_index: int) -> None:
        _require(through_index >= 0, "through_index must not be negative")
        with self._lock:
            _require(through_index <= len(self._log), "cannot commit beyond the log")
            self._commit_index = max(self._commit_index, through_index)

    def apply_committed(self, through_index: int) -> None:
        _require(through_index >= 0, "through_index must not be negative")
        with self._lock:
            _require(through_index <= self._commit_index, "cannot apply beyond the commit")
            self._check_not_lost(self._last_applied + 1, through_index)
            while self._last_applied < through_index:
                entry = self._log[self._last_applied]
                kind = entry.WhichOneof("command")
                if kind != "no_op":
                    self._results[entry.log_index] = auction.ClientResult(
                        code=auction.RESULT_CODE_OK,
                        request_id=getattr(entry, kind).request_id,
                        committed_log_index=entry.log_index,
                    )
                self._last_applied = entry.log_index

    def result_at(self, index: int) -> auction.ClientResult | None:
        _require(index >= 1, "index must be at least 1")
        with self._lock:
            result = self._results.get(index)
            if result is None:
                return None
            detached = auction.ClientResult()
            detached.CopyFrom(result)
            return detached


class FakeNetwork:
    """Connects node objects in one process and can break the links between them.

    Deadlines are compared with `clock`. If a test passes made-up times to
    on_timer, give the network the same made-up clock.
    """

    def __init__(self, clock: Callable[[], float] = time.monotonic) -> None:
        self.clock = clock
        self._lock = threading.Lock()
        self._nodes: dict[str, Consensus] = {}
        self._blocked: set[tuple[str, str]] = set()

    def add_node(self, node_id: str, node: Consensus) -> None:
        """Add a node, or replace it after a simulated restart."""
        with self._lock:
            self._nodes[node_id] = node

    def block(self, source: str, target: str) -> None:
        """Lose messages from source to target; the other direction still works."""
        with self._lock:
            self._blocked.add((source, target))

    def isolate(self, node_id: str) -> None:
        """Cut one node off from all others, in both directions."""
        with self._lock:
            for other in self._nodes:
                if other != node_id:
                    self._blocked.update({(node_id, other), (other, node_id)})

    def heal(self) -> None:
        """Restore every link."""
        with self._lock:
            self._blocked.clear()

    def is_blocked(self, source: str, target: str) -> bool:
        with self._lock:
            return (source, target) in self._blocked

    def node(self, node_id: str) -> Consensus:
        with self._lock:
            if node_id not in self._nodes:
                raise ValueError(f"unknown peer: {node_id}")
            return self._nodes[node_id]


class FakePeerTransport:
    """One node's sending side: calls the target node object directly.

    A blocked reply means the target handled the request but the sender never
    finds out, as on a real network. Logical clocks are not stamped here.
    """

    def __init__(self, node_id: str, network: FakeNetwork) -> None:
        self._node_id = node_id
        self._network = network

    def request_vote(
        self, peer_id: str, request: cluster.RequestVoteRequest, *, deadline: float
    ) -> cluster.RequestVoteResponse:
        return self._call(peer_id, "handle_request_vote", request, deadline)

    def append_entries(
        self, peer_id: str, request: cluster.AppendEntriesRequest, *, deadline: float
    ) -> cluster.AppendEntriesResponse:
        return self._call(peer_id, "handle_append_entries", request, deadline)

    def _call(self, peer_id: str, handler: str, request, deadline: float):
        # No lock is held during the handler, so nodes may call each other freely.
        node = self._network.node(peer_id)
        self._check_deadline(deadline)
        self._check_link(self._node_id, peer_id)
        try:
            response = getattr(node, handler)(_copy(request))
        except (ValueError, StorageError) as error:
            # Over gRPC these arrive as INVALID_ARGUMENT or INTERNAL.
            raise TransportError(f"{peer_id} rejected the call: {error}") from error
        self._check_link(peer_id, self._node_id)
        self._check_deadline(deadline)
        return _copy(response)

    def _check_link(self, source: str, target: str) -> None:
        if self._network.is_blocked(source, target):
            raise TransportError(f"link {source} -> {target} is blocked")

    def _check_deadline(self, deadline: float) -> None:
        if self._network.clock() >= deadline:
            raise TransportError("deadline has passed")


def _require(condition: bool, message: str) -> None:
    if not condition:
        raise ValueError(message)


def _copy(message):
    """Detached copy, so sender and receiver never share a protobuf object."""
    duplicate = type(message)()
    duplicate.CopyFrom(message)
    return duplicate


def _check_batch(
    prev_index: int, prev_term: int, entries: Sequence[cluster.LogEntry]
) -> None:
    """Entries must follow the prefix without gaps, falling terms or empty commands."""
    for expected_index, entry in enumerate(entries, start=prev_index + 1):
        _require(entry.log_index == expected_index, f"expected log index {expected_index}")
        _require(entry.term >= max(prev_term, 1), "entry term is zero or goes back")
        _require(entry.WhichOneof("command") is not None, "entry has no command")
        _require(entry.no_op.ByteSize() == 0, "a no-op must be empty")
        prev_term = entry.term
