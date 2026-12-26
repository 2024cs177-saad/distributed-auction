"""Version 1 SQLite schema and lifecycle for a single auction replica."""

from collections.abc import Iterator
from contextlib import closing, contextmanager
from pathlib import Path
import sqlite3

from src.contracts import HardState, StorageError

SCHEMA_VERSION = 1
_MAX_TIMEOUT_SECONDS = (2**31 - 1) / 1000  # SQLite's busy timeout is an int in ms.
_MAX_TERM = 2**63 - 1  # SQLite INTEGER is signed, even though wire terms are uint64.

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
        if not 0 <= state.term <= _MAX_TERM:
            raise ValueError(f"Term must be between 0 and {_MAX_TERM}")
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

            progress = connection.execute(
                "SELECT id, commit_index, last_applied FROM replication_progress"
            ).fetchmany(2)
            if len(progress) != 1 or progress[0][0] != 1:
                raise StorageError(f"Missing or invalid replication_progress singleton in {self._path}")
            _, committed, applied = progress[0]
            (last_index,) = connection.execute(
                "SELECT COALESCE(MAX(log_index), 0) FROM raft_log"
            ).fetchone()
            if not (
                isinstance(applied, int)
                and isinstance(committed, int)
                and isinstance(last_index, int)
                and 0 <= applied <= committed <= last_index
            ):
                raise StorageError(f"Invalid replication progress in {self._path}")
