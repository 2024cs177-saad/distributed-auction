"""Owner: Saad. Local replication over a node's validated SQLite storage."""

from collections.abc import Sequence
from threading import Lock

from proto import auction_pb2 as auction
from proto import cluster_pb2 as cluster
from src.contracts import AuctionSnapshot, LogProgress, MergeResult, RecordedRequest, StateMachine, StorageError
from src.storage import SQLiteStorage, _RaftLog

_MAX_LOG_COUNTER = 2**63 - 1  # Durable SQLite counters are signed 64-bit.


def _validate_counter(value: int, name: str) -> None:
    if (
        isinstance(value, bool)
        or not isinstance(value, int)
        or not 0 <= value <= _MAX_LOG_COUNTER
    ):
        raise ValueError(f"{name} must be an integer between 0 and {_MAX_LOG_COUNTER}")


def _validate_prefix(index: int, term: int) -> None:
    _validate_counter(index, "Prefix index")
    _validate_counter(term, "Prefix term")
    if (index == 0) != (term == 0):
        raise ValueError("Prefix index and term must both be zero for the empty sentinel")


def _validate_merge(prev_index: int, prev_term: int, entries: Sequence[cluster.LogEntry]) -> None:
    _validate_prefix(prev_index, prev_term)
    if prev_index + len(entries) > _MAX_LOG_COUNTER:
        raise ValueError("Incoming log indexes exceed the SQLite integer range")
    # Validate the entire batch, even entries we won't write.
    _RaftLog._sequential_rows(entries, prev_index + 1, prev_term)


def _same_entry_content(stored: cluster.LogEntry, incoming: cluster.LogEntry) -> bool:
    """Compare content at an already matching index and term."""
    command = stored.WhichOneof("command")
    # Storage discards unknown outer fields, but preserves the inner protobuf.
    return (
        stored.logical_clock == incoming.logical_clock
        and command == incoming.WhichOneof("command")
        and getattr(stored, command) == getattr(incoming, command)
    )


def _merge_scoped(
    log: _RaftLog, prev_index: int, prev_term: int, entries: Sequence[cluster.LogEntry]
) -> MergeResult:
    """Reconcile on the caller's writer transaction without committing it."""
    progress = log.progress()
    if not log.matches_prefix(prev_index, prev_term):
        return MergeResult(False, None)

    match_index = prev_index + len(entries)
    overlap = min(match_index, progress.last_log_index) - prev_index
    if overlap:
        stored_entries = log.entries_from(prev_index + 1, limit=overlap)
        first_conflict = None
        for offset, stored in enumerate(stored_entries):
            incoming = entries[offset]
            if stored.term == incoming.term:
                if not _same_entry_content(stored, incoming):
                    raise StorageError(f"Different content at log index {stored.log_index} in the same term")
            else:
                if stored.log_index <= progress.commit_index:
                    raise StorageError(f"Conflict at committed log index {stored.log_index}")
                if first_conflict is None:
                    first_conflict = offset
        if first_conflict is not None:
            log.replace_suffix(prev_index + 1 + first_conflict, entries[first_conflict:])
            return MergeResult(True, match_index)

    if overlap < len(entries):
        log.append_entries(entries[overlap:])
    return MergeResult(True, match_index)


class SQLiteReplication:
    """SQLite-backed Replication implementation for one node.

    Route application for a node database through one facade. The application
    lock does not coordinate other instances or direct storage callers.
    """

    def __init__(self, storage: SQLiteStorage, state_machine: StateMachine) -> None:
        self._storage = storage
        self._state_machine = state_machine
        self._application_lock = Lock()

    def progress(self) -> LogProgress:
        return self._storage.progress()

    def validated_progress(self) -> LogProgress:
        return self._storage.validated_progress()

    def term_at(self, index: int) -> int | None:
        return self._storage.term_at(index)

    def entries_from(self, index: int, *, limit: int) -> tuple[cluster.LogEntry, ...]:
        return self._storage.entries_from(index, limit=limit)

    def append_local(self, entry: cluster.LogEntry) -> None:
        self._storage.append_local(entry)

    def matches_prefix(self, index: int, term: int) -> bool:
        """Check the predecessor and its index continuity in one read snapshot.

        Reconciliation must recheck the prefix inside its SQLite writer scope.
        """
        _validate_prefix(index, term)
        return self._storage._matches_prefix(index, term)

    def merge_entries(
        self, prev_index: int, prev_term: int, entries: Sequence[cluster.LogEntry]
    ) -> MergeResult:
        """Durably reconcile a batch without advancing commitment or application."""
        _validate_merge(prev_index, prev_term, entries)
        with self._storage.log_write_transaction() as log:
            result = _merge_scoped(log, prev_index, prev_term, entries)
        return result

    def reconcile_follower(
        self,
        prev_index: int,
        prev_term: int,
        entries: Sequence[cluster.LogEntry],
        leader_commit: int,
    ) -> MergeResult:
        """Reconcile and commit through the matched bound, without applying entries."""
        _validate_counter(leader_commit, "Leader commit")
        _validate_merge(prev_index, prev_term, entries)
        if not entries:
            progress = self._storage._matched_prefix_progress(prev_index, prev_term)
            if progress is None:
                return MergeResult(False, None)
            if min(leader_commit, prev_index) <= progress.commit_index:
                return MergeResult(True, prev_index)

        # Recheck the prefix and progress under the writer lock; a read is not a reservation.
        with self._storage.log_write_transaction() as log:
            result = _merge_scoped(log, prev_index, prev_term, entries)
            if result.matched:
                assert result.match_index is not None
                log.advance_commit(min(leader_commit, result.match_index))
        return result

    def advance_commit(self, through_index: int) -> None:
        """Persist a commitment already authorized by consensus."""
        self._storage.advance_commit(through_index)

    def apply_committed(self, through_index: int) -> None:
        """Apply through a fixed, already committed target, one transaction per entry."""
        _validate_counter(through_index, "Application target")
        # Storage selects the next entry but has no target bound. Serialize the
        # check and application loop; unrelated log operations can still proceed.
        with self._application_lock:
            progress = self._storage.progress()
            if through_index > progress.commit_index:
                raise ValueError("Application target cannot exceed the commit index")
            while progress.last_applied < through_index:
                self._storage.apply_next_committed(self._state_machine)
                updated = self._storage.progress()
                if updated.last_applied <= progress.last_applied:
                    raise StorageError(f"Application did not advance past log index {progress.last_applied}")
                progress = updated

    def result_at(self, index: int) -> auction.ClientResult | None:
        return self._storage.result_at(index)

    def auction_snapshot(self, auction_id: str) -> AuctionSnapshot:
        """Return a coherent local snapshot, without establishing read authority."""
        return self._storage.auction_snapshot(auction_id)

    def recorded_request(self, request_id: str) -> RecordedRequest | None:
        """Return the original applied outcome from this replica's local state."""
        return self._storage.recorded_request(request_id)
