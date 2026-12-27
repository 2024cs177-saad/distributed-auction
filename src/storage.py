"""Version 1 SQLite schema and lifecycle for a single auction replica."""

from collections.abc import Iterator, Sequence
from contextlib import closing, contextmanager
from pathlib import Path
import sqlite3
from uuid import UUID

from google.protobuf.message import DecodeError, EncodeError

from proto import auction_pb2 as auction
from proto import cluster_pb2 as cluster
from src.contracts import AuctionSnapshot, HardState, LogProgress, StorageError

SCHEMA_VERSION = 1
_MAX_TIMEOUT_SECONDS = (2**31 - 1) / 1000  # SQLite's busy timeout is an int in ms.
_MAX_SQLITE_INTEGER = 2**63 - 1  # SQLite INTEGER is signed; protobuf log counters are uint64.
_COMMAND_TYPES = frozenset({"create", "bid", "close", "no_op"})
_LOG_COLUMNS = "log_index, term, logical_clock, command_type, command_payload"
_LogRow = tuple[int, int, int, str, bytes]
_HIGHEST_BID_FIELDS = ("highest_bid_lkr", "highest_bidder_id", "highest_bidder_name")
_AUCTION_COLUMNS = ", ".join(
    ("auction_id", "item_name", "starting_price_lkr", "status", *_HIGHEST_BID_FIELDS)
)
_STATUS_TO_SQL = {
    auction.AUCTION_STATUS_OPEN: "OPEN",
    auction.AUCTION_STATUS_CLOSED: "CLOSED",
}
_STATUS_FROM_SQL = {label: status for status, label in _STATUS_TO_SQL.items()}
_AuctionRow = tuple[str, str, int, str, int | None, str | None, str | None]

_TABLES = {
    "hard_state": """
        CREATE TABLE hard_state (
            id INTEGER PRIMARY KEY CHECK (id = 1),
            current_term INTEGER NOT NULL DEFAULT 0 CHECK (current_term >= 0),
            voted_for TEXT CHECK (
                voted_for IS NULL OR (current_term > 0 AND length(voted_for) > 0)
            )
        ) STRICT
    """,
    "raft_log": """
        CREATE TABLE raft_log (
            log_index INTEGER PRIMARY KEY CHECK (log_index > 0),
            term INTEGER NOT NULL CHECK (term > 0),
            logical_clock INTEGER NOT NULL CHECK (logical_clock >= 0),
            command_type TEXT NOT NULL CHECK (command_type IN ('create', 'bid', 'close', 'no_op')),
            command_payload BLOB NOT NULL
        ) STRICT
    """,
    "replication_progress": """
        CREATE TABLE replication_progress (
            id INTEGER PRIMARY KEY CHECK (id = 1),
            commit_index INTEGER NOT NULL DEFAULT 0,
            last_applied INTEGER NOT NULL DEFAULT 0,
            CHECK (0 <= last_applied AND last_applied <= commit_index)
        ) STRICT
    """,
    "auctions": """
        CREATE TABLE auctions (
            auction_id TEXT PRIMARY KEY CHECK (length(auction_id) > 0),
            item_name TEXT NOT NULL CHECK (length(item_name) > 0),
            starting_price_lkr INTEGER NOT NULL CHECK (starting_price_lkr > 0),
            status TEXT NOT NULL CHECK (status IN ('OPEN', 'CLOSED')),
            highest_bid_lkr INTEGER,
            highest_bidder_id TEXT,
            highest_bidder_name TEXT,
            CHECK (
                (highest_bid_lkr IS NULL AND highest_bidder_id IS NULL
                    AND highest_bidder_name IS NULL)
                OR
                (highest_bid_lkr IS NOT NULL AND highest_bid_lkr >= starting_price_lkr
                    AND highest_bidder_id IS NOT NULL
                    AND length(highest_bidder_id) = 36
                    AND instr(highest_bidder_id, char(0)) = 0
                    AND substr(highest_bidder_id, 9, 1) = '-'
                    AND substr(highest_bidder_id, 14, 1) = '-'
                    AND substr(highest_bidder_id, 19, 1) = '-'
                    AND substr(highest_bidder_id, 24, 1) = '-'
                    AND length(replace(highest_bidder_id, '-', '')) = 32
                    AND replace(highest_bidder_id, '-', '') NOT GLOB '*[^0-9a-fA-F]*'
                    AND highest_bidder_name IS NOT NULL
                    AND length(trim(highest_bidder_name, char(9, 10, 11, 12, 13, 32))) > 0)
            )
        ) STRICT
    """,
    "processed_requests": """
        CREATE TABLE processed_requests (
            request_id TEXT PRIMARY KEY CHECK (length(request_id) > 0),
            original_log_index INTEGER UNIQUE NOT NULL
                REFERENCES raft_log(log_index) ON DELETE RESTRICT
        ) STRICT
    """,
    "applied_results": """
        CREATE TABLE applied_results (
            log_index INTEGER PRIMARY KEY REFERENCES raft_log(log_index) ON DELETE RESTRICT,
            result_payload BLOB NOT NULL
        ) STRICT
    """,
}


def _validate_log_integer(value: int, name: str, *, minimum: int = 1) -> None:
    if (
        isinstance(value, bool)
        or not isinstance(value, int)
        or not minimum <= value <= _MAX_SQLITE_INTEGER
    ):
        raise ValueError(f"{name} must be an integer between {minimum} and {_MAX_SQLITE_INTEGER}")


def _encode_entry(entry: cluster.LogEntry) -> _LogRow:
    if not isinstance(entry, cluster.LogEntry):
        raise ValueError("Expected a LogEntry")
    _validate_log_integer(entry.log_index, "log index")
    _validate_log_integer(entry.term, "term")
    _validate_log_integer(entry.logical_clock, "logical clock", minimum=0)
    command_type = entry.WhichOneof("command")
    if command_type is None or command_type not in _COMMAND_TYPES:
        raise ValueError("LogEntry must select a supported command")
    command = getattr(entry, command_type)
    try:
        payload = command.SerializeToString()
    except EncodeError as exc:
        raise ValueError("Invalid log command encoding") from exc
    if command_type == "no_op" and payload:
        raise ValueError("NoOp payload must be empty")
    if command_type != "no_op" and not command.ListFields():
        raise ValueError("Mutation payload must contain a known command field")
    return entry.log_index, entry.term, entry.logical_clock, command_type, payload


def _decode_entry(row: _LogRow) -> cluster.LogEntry:
    index, term, clock, command_type, payload = row
    try:
        _validate_log_integer(index, "log index")
        _validate_log_integer(term, "term")
        _validate_log_integer(clock, "logical clock", minimum=0)
        if command_type not in _COMMAND_TYPES or not isinstance(payload, bytes):
            raise ValueError("Unsupported command type or nonbinary payload")
        if command_type == "no_op" and payload:
            raise ValueError("NoOp payload must be empty")
        entry = cluster.LogEntry(log_index=index, term=term, logical_clock=clock)
        command = getattr(entry, command_type)
        command.ParseFromString(payload)
        command.SetInParent()  # Preserve the selected arm even for an empty NoOp.
        if command_type != "no_op" and not command.ListFields():
            raise ValueError("Mutation payload must contain a known command field")
    except (ValueError, DecodeError) as exc:
        raise StorageError(f"Invalid persisted log entry at index {index}: {exc}") from exc
    return entry


class _RaftLog:
    """Connection-scoped log operations. Mutations require an active write transaction."""

    def __init__(self, connection: sqlite3.Connection) -> None:
        self._connection = connection

    def last_log_position(self) -> tuple[int, int]:
        row = self._connection.execute(
            "SELECT log_index, term FROM raft_log ORDER BY log_index DESC LIMIT 1"
        ).fetchone()
        if row is None:
            return 0, 0
        index, term = row
        try:
            _validate_log_integer(index, "log index")
            _validate_log_integer(term, "term")
        except ValueError as exc:
            raise StorageError(f"Invalid persisted log tail: {exc}") from exc
        return index, term

    def progress(self) -> LogProgress:
        rows = self._connection.execute(
            "SELECT id, commit_index, last_applied FROM replication_progress"
        ).fetchmany(2)
        if len(rows) != 1 or rows[0][0] != 1:
            raise StorageError("Missing or invalid replication_progress singleton")
        _, committed, applied = rows[0]
        last_index, last_term = self.last_log_position()
        if not (
            isinstance(applied, int)
            and isinstance(committed, int)
            and 0 <= applied <= committed <= last_index
        ):
            raise StorageError(
                f"Invalid replication progress: last_applied={applied}, "
                f"commit_index={committed}, log tail={last_index}"
            )
        return LogProgress(last_index, last_term, committed, applied)

    def advance_commit(self, through_index: int) -> None:
        _validate_log_integer(through_index, "commit index", minimum=0)
        current = self.progress()
        if through_index > current.last_log_index:
            raise ValueError("Commit index cannot exceed the stored log tail")
        if through_index <= current.commit_index:
            return

        with self._mutation():
            self._connection.execute(
                "UPDATE replication_progress SET commit_index = ? WHERE id = 1", (through_index,)
            )

    def entry_at(self, index: int) -> cluster.LogEntry | None:
        _validate_log_integer(index, "log index")
        row = self._connection.execute(
            f"SELECT {_LOG_COLUMNS} FROM raft_log WHERE log_index = ?", (index,)
        ).fetchone()
        return _decode_entry(row) if row is not None else None

    def term_at(self, index: int) -> int | None:
        _validate_log_integer(index, "log index", minimum=0)
        if index == 0:
            return 0
        row = self._connection.execute(
            "SELECT term FROM raft_log WHERE log_index = ?", (index,)
        ).fetchone()
        if row is None:
            return None
        (term,) = row
        try:
            _validate_log_integer(term, "term")
        except ValueError as exc:
            raise StorageError(f"Invalid persisted term at index {index}: {exc}") from exc
        return term

    def entries_from(self, index: int, *, limit: int) -> tuple[cluster.LogEntry, ...]:
        _validate_log_integer(index, "log index")
        _validate_log_integer(limit, "limit")
        rows = self._connection.execute(
            f"SELECT {_LOG_COLUMNS} FROM raft_log WHERE log_index >= ? ORDER BY log_index LIMIT ?",
            (index, limit),
        )
        entries = []
        for expected, row in enumerate(rows, start=index):
            if row[0] != expected:
                raise StorageError(f"Gap in persisted log at index {expected}")
            entries.append(_decode_entry(row))
        return tuple(entries)

    def append_entries(self, entries: Sequence[cluster.LogEntry]) -> None:
        if len(entries) == 0:
            return
        tail_index, tail_term = self.last_log_position()
        rows = self._sequential_rows(entries, tail_index + 1, tail_term)
        with self._mutation():
            self._insert_rows(rows)

    def replace_suffix(self, start_index: int, entries: Sequence[cluster.LogEntry]) -> None:
        if len(entries) == 0:
            raise ValueError("Replacement must contain entries; use truncate_suffix for explicit deletion")
        self._change_suffix(start_index, entries)

    def truncate_suffix(self, start_index: int) -> None:
        self._change_suffix(start_index, ())

    def _change_suffix(self, start_index: int, entries: Sequence[cluster.LogEntry]) -> None:
        _validate_log_integer(start_index, "suffix start index")
        current = self.progress()
        if start_index <= current.commit_index:
            raise ValueError("Cannot delete or replace committed log entries")
        if start_index > current.last_log_index + 1:
            raise ValueError("Suffix start index would leave a gap in the log")

        previous_term = self.term_at(start_index - 1)
        if previous_term is None:
            raise StorageError(f"Missing log entry before suffix at index {start_index}")
        rows = self._sequential_rows(entries, start_index, previous_term)
        with self._mutation():
            self._connection.execute("DELETE FROM raft_log WHERE log_index >= ?", (start_index,))
            self._insert_rows(rows)

    @staticmethod
    def _sequential_rows(
        entries: Sequence[cluster.LogEntry], start_index: int, previous_term: int
    ) -> list[_LogRow]:
        rows = []
        for expected, entry in enumerate(entries, start=start_index):
            row = _encode_entry(entry)
            if row[0] != expected:
                raise ValueError(f"Expected sequential log index {expected}, got {row[0]}")
            if row[1] < previous_term:
                raise ValueError(f"Log term cannot decrease at index {expected}")
            rows.append(row)
            previous_term = row[1]
        return rows

    def _insert_rows(self, rows: list[_LogRow]) -> None:
        self._connection.executemany(
            f"INSERT INTO raft_log ({_LOG_COLUMNS}) VALUES (?, ?, ?, ?, ?)", rows
        )

    @contextmanager
    def _mutation(self) -> Iterator[None]:
        # A caller may catch a failure inside the outer transaction. Undo this whole
        # batch or suffix change before allowing that transaction to continue.
        connection = self._connection
        if not connection.in_transaction:
            raise StorageError("Log mutations require an active write transaction")
        connection.execute("SAVEPOINT raft_log_mutation")
        try:
            yield
            connection.execute("RELEASE raft_log_mutation")
        except BaseException as exc:
            if connection.in_transaction:
                connection.execute("ROLLBACK TO raft_log_mutation")
                connection.execute("RELEASE raft_log_mutation")
            if isinstance(exc, sqlite3.Error):
                raise StorageError(f"Raft log mutation failed: {exc}") from exc
            raise


def _validate_auction_text(value: str, name: str) -> None:
    if not isinstance(value, str):
        raise TypeError(f"{name} must be a string")
    if not value.strip() or value.startswith("\0"):
        raise ValueError(f"{name} must be nonblank")


def _validate_auction_row(row: _AuctionRow) -> None:
    auction_id, item_name, starting_price, status, bid, bidder_id, bidder_name = row
    _validate_auction_text(auction_id, "auction ID")
    _validate_auction_text(item_name, "item name")
    _validate_log_integer(starting_price, "starting price")
    if status not in _STATUS_FROM_SQL:
        raise ValueError("Auction status must be OPEN or CLOSED")
    if bid is None and bidder_id is None and bidder_name is None:
        return
    if bid is None or bidder_id is None or bidder_name is None:
        raise ValueError("Highest bid, bidder ID and bidder name must all be present or absent")

    _validate_log_integer(bid, "highest bid", minimum=starting_price)
    _validate_auction_text(bidder_id, "bidder ID")
    _validate_auction_text(bidder_name, "bidder name")
    try:
        parsed_id = UUID(bidder_id)
    except ValueError as exc:
        raise ValueError("Bidder ID must be a full hyphenated UUID") from exc
    if str(parsed_id) != bidder_id.lower():
        raise ValueError("Bidder ID must be a full hyphenated UUID")


class _AuctionRows:
    """Implement the auction portion of AuctionTransaction on a caller-owned transaction."""

    def __init__(self, connection: sqlite3.Connection) -> None:
        self._connection = connection

    def get_auction(self, auction_id: str) -> auction.Auction | None:
        if not self._connection.in_transaction:
            raise StorageError("Auction reads require an active transaction")
        _validate_auction_text(auction_id, "auction ID")
        try:
            row = self._connection.execute(
                f"SELECT {_AUCTION_COLUMNS} FROM auctions WHERE auction_id = ?", (auction_id,)
            ).fetchone()
        except sqlite3.Error as exc:
            raise StorageError(f"Could not read auction {auction_id!r}: {exc}") from exc
        if row is None:
            return None

        try:
            _validate_auction_row(row)
        except (TypeError, ValueError) as exc:
            raise StorageError(f"Invalid persisted auction {auction_id!r}: {exc}") from exc
        stored_id, item_name, starting_price, status, bid, bidder_id, bidder_name = row
        snapshot = auction.Auction(
            auction_id=stored_id, item_name=item_name,
            starting_price_lkr=starting_price, status=_STATUS_FROM_SQL[status],
        )
        if bid is not None:
            snapshot.highest_bid_lkr = bid
            snapshot.highest_bidder_id = bidder_id
            snapshot.highest_bidder_name = bidder_name
        return snapshot

    def put_auction(self, snapshot: auction.Auction) -> None:
        if not self._connection.in_transaction:
            raise StorageError("Auction writes require an active transaction")
        if not isinstance(snapshot, auction.Auction):
            raise TypeError("Expected an Auction snapshot")
        status = _STATUS_TO_SQL.get(snapshot.status)
        if status is None:
            raise ValueError("Auction status must be OPEN or CLOSED")
        row = (
            snapshot.auction_id, snapshot.item_name, snapshot.starting_price_lkr, status,
            snapshot.highest_bid_lkr if snapshot.HasField("highest_bid_lkr") else None,
            snapshot.highest_bidder_id if snapshot.HasField("highest_bidder_id") else None,
            snapshot.highest_bidder_name if snapshot.HasField("highest_bidder_name") else None,
        )
        _validate_auction_row(row)
        try:
            self._connection.execute(
                f"""INSERT INTO auctions ({_AUCTION_COLUMNS}) VALUES (?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT (auction_id) DO UPDATE SET
                        item_name = excluded.item_name,
                        starting_price_lkr = excluded.starting_price_lkr,
                        status = excluded.status,
                        highest_bid_lkr = excluded.highest_bid_lkr,
                        highest_bidder_id = excluded.highest_bidder_id,
                        highest_bidder_name = excluded.highest_bidder_name""",
                row,
            )
        except sqlite3.Error as exc:
            raise StorageError(f"Could not write auction {snapshot.auction_id!r}: {exc}") from exc


class SQLiteStorage:
    """Configure a node database; use create() to provision or open() to reopen."""

    def __init__(self, database_path: str | Path, *, timeout_seconds: float = 5.0) -> None:
        if not isinstance(database_path, (str, Path)):
            raise TypeError("database_path must be a string or Path")
        path_text = str(database_path)
        if (
            not path_text.strip()
            or "\0" in path_text
            or path_text == ":memory:"
            or path_text.lower().startswith("file:")
        ):
            raise ValueError("database_path must be a filesystem path, not a SQLite URI")
        if isinstance(timeout_seconds, bool) or not isinstance(timeout_seconds, (int, float)):
            raise TypeError("timeout_seconds must be a number")
        if not 0 <= timeout_seconds <= _MAX_TIMEOUT_SECONDS:
            raise ValueError(f"timeout_seconds must be between 0 and {_MAX_TIMEOUT_SECONDS}")

        self._path = Path(database_path).absolute()
        if self._path.is_dir():
            raise ValueError("database_path must identify a file, not a directory")
        self._timeout_seconds = float(timeout_seconds)

    @classmethod
    def create(cls, database_path: str | Path, *, timeout_seconds: float = 5.0) -> "SQLiteStorage":
        """Provision a fresh database. Never replace an existing file."""
        storage = cls(database_path, timeout_seconds=timeout_seconds)
        storage._require_strict_support()
        try:
            storage._path.parent.mkdir(parents=True, exist_ok=True)
            # Reserve the file exclusively; the SQLite connection itself never creates files.
            storage._path.open("xb").close()
        except OSError as exc:
            raise StorageError(f"Cannot provision database {storage._path}: {exc}") from exc

        with storage._connection() as connection:
            journal_mode = connection.execute("PRAGMA journal_mode = WAL").fetchone()
            if journal_mode != ("wal",):
                raise StorageError(f"Cannot enable WAL for {storage._path}")
            storage._initialize_schema(connection)
        return storage

    @classmethod
    def open(cls, database_path: str | Path, *, timeout_seconds: float = 5.0) -> "SQLiteStorage":
        """Validate an existing database without creating or repairing it."""
        storage = cls(database_path, timeout_seconds=timeout_seconds)
        storage._require_strict_support()
        with storage._connection() as connection:
            storage._validate_existing(connection)
        return storage

    def load_hard_state(self) -> HardState:
        """Read the durable term and vote together; never seed a missing row."""
        with self._connection() as connection:
            return self._read_hard_state(connection)

    def save_hard_state(self, state: HardState) -> None:
        """Persist a valid term/vote transition before returning."""
        with self._connection() as connection, connection:
            # Acquire the writer lock before reading the vote another writer may set.
            connection.execute("BEGIN IMMEDIATE")
            current = self._read_hard_state(connection)
            self._validate_hard_state(state)
            if state.term < current.term:
                raise ValueError("Current term cannot decrease")
            if (
                state.term == current.term
                and current.voted_for is not None
                and state.voted_for != current.voted_for
            ):
                raise ValueError("Cannot change or clear a cast vote in the same term")

            connection.execute(
                "UPDATE hard_state SET current_term = ?, voted_for = ? WHERE id = 1",
                (state.term, state.voted_for),
            )

    def last_log_position(self) -> tuple[int, int]:
        """Return the last (index, term) together, or (0, 0) for an empty log."""
        with self._connection() as connection:
            return _RaftLog(connection).last_log_position()

    def progress(self) -> LogProgress:
        """Read the stored tail and both watermarks from one SQLite read snapshot."""
        with self._connection() as connection, connection:
            connection.execute("BEGIN")
            return _RaftLog(connection).progress()

    def auction_snapshot(self, auction_id: str) -> AuctionSnapshot:
        """Read a local auction and its applied index from one SQLite snapshot."""
        with self._connection() as connection, connection:
            connection.execute("BEGIN")
            progress = _RaftLog(connection).progress()
            snapshot = _AuctionRows(connection).get_auction(auction_id)
            return AuctionSnapshot(snapshot, progress.last_applied)

    def advance_commit(self, through_index: int) -> None:
        """Durably advance the local commit watermark; ignore valid stale or repeated indexes."""
        with self.log_write_transaction() as log:
            log.advance_commit(through_index)

    def entry_at(self, index: int) -> cluster.LogEntry | None:
        with self._connection() as connection:
            return _RaftLog(connection).entry_at(index)

    def term_at(self, index: int) -> int | None:
        with self._connection() as connection:
            return _RaftLog(connection).term_at(index)

    def entries_from(self, index: int, *, limit: int) -> tuple[cluster.LogEntry, ...]:
        with self._connection() as connection:
            return _RaftLog(connection).entries_from(index, limit=limit)

    def append_local(self, entry: cluster.LogEntry) -> None:
        self.append_entries((entry,))

    def append_entries(self, entries: Sequence[cluster.LogEntry]) -> None:
        with self.log_write_transaction() as log:
            log.append_entries(entries)

    def replace_suffix(self, start_index: int, entries: Sequence[cluster.LogEntry]) -> None:
        with self.log_write_transaction() as log:
            log.replace_suffix(start_index, entries)

    def truncate_suffix(self, start_index: int) -> None:
        with self.log_write_transaction() as log:
            log.truncate_suffix(start_index)

    @contextmanager
    def log_write_transaction(self) -> Iterator[_RaftLog]:
        """Inspect and modify a log under one writer lock; use only inside the context."""
        with self._connection() as connection, connection:
            connection.execute("BEGIN IMMEDIATE")
            yield _RaftLog(connection)

    def _read_hard_state(self, connection: sqlite3.Connection) -> HardState:
        rows = connection.execute("SELECT id, current_term, voted_for FROM hard_state").fetchmany(2)
        if len(rows) != 1 or rows[0][0] != 1:
            raise StorageError(f"Missing or invalid hard_state singleton in {self._path}")

        _, term, voted_for = rows[0]
        state = HardState(term, voted_for)
        try:
            self._validate_hard_state(state)
        except ValueError as exc:
            raise StorageError(f"Invalid term or vote in {self._path}: {exc}") from exc
        return state

    @staticmethod
    def _validate_hard_state(state: HardState) -> None:
        if isinstance(state.term, bool) or not isinstance(state.term, int):
            raise ValueError("Term must be an integer")
        if not 0 <= state.term <= _MAX_SQLITE_INTEGER:
            raise ValueError(f"Term must be between 0 and {_MAX_SQLITE_INTEGER}")
        if state.voted_for is not None:
            if not isinstance(state.voted_for, str) or not state.voted_for.strip():
                raise ValueError("Vote must be a nonblank candidate ID")
            if state.term == 0:
                raise ValueError("Term zero cannot contain a vote")

    @staticmethod
    def _require_strict_support() -> None:
        if sqlite3.sqlite_version_info < (3, 37, 0):
            raise StorageError("SQLite 3.37 or newer is required for STRICT tables")

    @contextmanager
    def _connection(self) -> Iterator[sqlite3.Connection]:
        """Provide a configured connection and explicitly close it at operation exit."""
        uri = self._path.as_uri() + "?mode=rw"
        try:
            with closing(sqlite3.connect(
                uri, uri=True, isolation_level=None, timeout=self._timeout_seconds
            )) as connection:
                connection.execute("PRAGMA synchronous = FULL")
                connection.execute("PRAGMA foreign_keys = ON")
                if connection.execute("PRAGMA foreign_keys").fetchone() != (1,):
                    raise StorageError(f"Cannot enable foreign keys for {self._path}")
                yield connection
        except sqlite3.Error as exc:
            raise StorageError(f"SQLite operation failed for {self._path}: {exc}") from exc

    @staticmethod
    def _initialize_schema(connection: sqlite3.Connection) -> None:
        # With isolation_level=None, BEGIN is explicit; the context commits or rolls back.
        with connection:
            connection.execute("BEGIN IMMEDIATE")
            for statement in _TABLES.values():
                connection.execute(statement)
            connection.execute("INSERT INTO hard_state (id) VALUES (1)")
            connection.execute("INSERT INTO replication_progress (id) VALUES (1)")
            connection.execute(f"PRAGMA user_version = {SCHEMA_VERSION}")

    def _validate_existing(self, connection: sqlite3.Connection) -> None:
        if connection.execute("PRAGMA journal_mode").fetchone() != ("wal",):
            raise StorageError(f"Expected WAL journal mode for {self._path}")

        # All checks observe the same snapshot, without taking a writer lock.
        with connection:
            connection.execute("BEGIN")
            (version,) = connection.execute("PRAGMA user_version").fetchone()
            if version != SCHEMA_VERSION:
                raise StorageError(f"Unsupported schema version {version} for {self._path}")

            strict_tables = {
                name for schema, name, kind, _, _, strict in connection.execute("PRAGMA table_list")
                if schema == "main" and kind == "table" and strict
            }
            missing = _TABLES.keys() - strict_tables
            if missing:
                names = ", ".join(sorted(missing))
                raise StorageError(f"Missing required STRICT tables in {self._path}: {names}")
            if connection.execute("PRAGMA integrity_check").fetchall() != [("ok",)]:
                raise StorageError(f"Integrity check failed for {self._path}")
            if connection.execute("PRAGMA foreign_key_check").fetchone() is not None:
                raise StorageError(f"Foreign key check failed for {self._path}")

            self._read_hard_state(connection)
            _RaftLog(connection).progress()
