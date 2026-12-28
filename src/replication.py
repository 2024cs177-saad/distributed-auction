"""Owner: Saad. Local replication over a node's validated SQLite storage."""

from proto import cluster_pb2 as cluster
from src.contracts import LogProgress, StateMachine
from src.storage import SQLiteStorage

_MAX_LOG_COUNTER = 2**63 - 1  # Durable SQLite counters are signed 64-bit.


class SQLiteReplication:
    """Partial Replication facade: local log operations and commitment only."""

    def __init__(self, storage: SQLiteStorage, state_machine: StateMachine) -> None:
        self._storage = storage
        # Ordered application will use this dependency in a later phase.
        self._state_machine = state_machine

    def progress(self) -> LogProgress:
        return self._storage.progress()

    def term_at(self, index: int) -> int | None:
        return self._storage.term_at(index)

    def entries_from(self, index: int, *, limit: int) -> tuple[cluster.LogEntry, ...]:
        return self._storage.entries_from(index, limit=limit)

    def append_local(self, entry: cluster.LogEntry) -> None:
        self._storage.append_local(entry)

    def matches_prefix(self, index: int, term: int) -> bool:
        """Check the predecessor without reserving it for a later write.

        Reconciliation must recheck the prefix inside its SQLite writer scope.
        """
        for name, value in (("index", index), ("term", term)):
            if (
                isinstance(value, bool)
                or not isinstance(value, int)
                or not 0 <= value <= _MAX_LOG_COUNTER
            ):
                raise ValueError(f"Prefix {name} must be an integer between 0 and {_MAX_LOG_COUNTER}")
        if (index == 0) != (term == 0):
            raise ValueError("Prefix index and term must both be zero for the empty sentinel")
        persisted_term = self.term_at(index)
        if persisted_term is not None:
            return persisted_term == term
        # The bounded lookup distinguishes an interior hole from a missing suffix.
        # If an append raced the first lookup, use the newer observation.
        entries = self.entries_from(index, limit=1)
        return bool(entries) and entries[0].term == term

    def advance_commit(self, through_index: int) -> None:
        """Persist a commitment already authorized by consensus."""
        self._storage.advance_commit(through_index)
