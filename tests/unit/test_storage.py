"""File-backed tests for version 1 database provisioning and reopening."""

from contextlib import closing
from pathlib import Path
import sqlite3

import pytest

from src.contracts import StorageError
from src.storage import SCHEMA_VERSION, SQLiteStorage


@pytest.fixture
def database(tmp_path: Path) -> Path:
    path = tmp_path / "n1" / "auction.sqlite3"
    SQLiteStorage.create(path)
    return path


def test_fresh_database_has_six_strict_tables_and_only_two_seed_rows(tmp_path: Path) -> None:
    path = tmp_path / "node #1" / "data" / "auction.sqlite3"
    SQLiteStorage.create(path)
    SQLiteStorage.open(path)

    with closing(sqlite3.connect(path)) as conn:
        tables = {
            name: strict for schema, name, kind, _, _, strict in conn.execute("PRAGMA table_list")
            if schema == "main" and kind == "table" and not name.startswith("sqlite_")
        }
        assert tables == {
            "hard_state": 1, "raft_log": 1, "replication_progress": 1,
            "auctions": 1, "processed_requests": 1, "applied_results": 1,
        }
        assert conn.execute("PRAGMA user_version").fetchone() == (SCHEMA_VERSION,) == (1,)
        assert conn.execute("SELECT * FROM hard_state").fetchall() == [(1, 0, None)]
        assert conn.execute("SELECT * FROM replication_progress").fetchall() == [(1, 0, 0)]
        for table in ("raft_log", "auctions", "processed_requests", "applied_results"):
            assert conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone() == (0,)


def test_open_preserves_rows_and_election_state(database: Path) -> None:
    with closing(sqlite3.connect(database)) as conn, conn:
        conn.execute("UPDATE hard_state SET current_term = 7, voted_for = 'n2'")
        conn.execute("INSERT INTO raft_log VALUES (1, 7, 0, 'no_op', X'')")
        conn.execute("UPDATE replication_progress SET commit_index = 1, last_applied = 1")
        conn.execute("INSERT INTO auctions VALUES ('A1', 'Laptop', 100, 'OPEN', NULL, NULL, NULL)")

    SQLiteStorage.open(database)
    with closing(sqlite3.connect(database)) as conn:
        assert conn.execute("SELECT * FROM hard_state").fetchall() == [(1, 7, "n2")]
        assert conn.execute("SELECT * FROM replication_progress").fetchall() == [(1, 1, 1)]
        assert conn.execute("SELECT command_payload FROM raft_log").fetchall() == [(b"",)]
        assert conn.execute("SELECT auction_id FROM auctions").fetchall() == [("A1",)]


def test_node_databases_are_independent(database: Path, tmp_path: Path) -> None:
    other = tmp_path / "n2" / "auction.sqlite3"
    SQLiteStorage.create(other)
    with closing(sqlite3.connect(database)) as conn, conn:
        conn.execute("UPDATE hard_state SET current_term = 3, voted_for = 'n1'")

    for path, expected in ((database, (3, "n1")), (other, (0, None))):
        SQLiteStorage.open(path)
        with closing(sqlite3.connect(path)) as conn:
            assert conn.execute("SELECT current_term, voted_for FROM hard_state").fetchone() == expected


@pytest.mark.parametrize("path", ["", "   ", ":memory:", "file:auction.sqlite3", "bad\0path"])
def test_invalid_database_paths_are_rejected(path: str) -> None:
    with pytest.raises(ValueError):
        SQLiteStorage(path)


def test_directory_is_not_a_database(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="directory"):
        SQLiteStorage(tmp_path)
    with pytest.raises(TypeError, match="database_path"):
        SQLiteStorage(None)


@pytest.mark.parametrize("timeout", [-1, float("inf"), float("-inf"), float("nan"), 2**31])
def test_invalid_timeout_ranges_are_rejected(tmp_path: Path, timeout: float) -> None:
    with pytest.raises(ValueError, match="timeout_seconds"):
        SQLiteStorage(tmp_path / "auction.sqlite3", timeout_seconds=timeout)


@pytest.mark.parametrize("timeout", [True, "1"])
def test_invalid_timeout_types_are_rejected(tmp_path: Path, timeout) -> None:
    with pytest.raises(TypeError, match="timeout_seconds"):
        SQLiteStorage(tmp_path / "auction.sqlite3", timeout_seconds=timeout)


def test_open_fails_without_creating_paths(tmp_path: Path) -> None:
    for path in (tmp_path / "missing.sqlite3", tmp_path / "missing_dir" / "auction.sqlite3"):
        with pytest.raises(StorageError):
            SQLiteStorage.open(path)
        assert not path.exists()
    assert not (tmp_path / "missing_dir").exists()


def test_create_does_not_overwrite_existing_files(database: Path, tmp_path: Path) -> None:
    empty = tmp_path / "empty.sqlite3"
    empty.touch()
    with closing(sqlite3.connect(database)) as conn, conn:
        conn.execute("UPDATE hard_state SET current_term = 5, voted_for = 'n3'")
    for path in (empty, database):
        with pytest.raises(StorageError) as error:
            SQLiteStorage.create(path)
        assert isinstance(error.value.__cause__, FileExistsError)
    assert empty.read_bytes() == b""
    with closing(sqlite3.connect(database)) as conn:
        assert conn.execute("SELECT * FROM hard_state").fetchall() == [(1, 5, "n3")]


@pytest.mark.parametrize(
    "statement",
    [
        "INSERT INTO hard_state (id) VALUES (2)",
        "UPDATE hard_state SET current_term = -1",
        "UPDATE hard_state SET voted_for = 'n2'",
        "UPDATE hard_state SET current_term = 1, voted_for = ''",
        "INSERT INTO raft_log VALUES (0, 1, 0, 'no_op', X'')",
        "INSERT INTO raft_log VALUES (1, 0, 0, 'no_op', X'')",
        "INSERT INTO raft_log VALUES (1, 1, -1, 'no_op', X'')",
        "INSERT INTO raft_log VALUES (1, 1, 0, 'unknown', X'')",
        "INSERT INTO raft_log VALUES (1, 1, 0, 'no_op', 'not a blob')",
        "INSERT INTO replication_progress (id) VALUES (2)",
        "UPDATE replication_progress SET last_applied = -1",
        "UPDATE replication_progress SET last_applied = 1",
        "INSERT INTO auctions (auction_id, item_name, starting_price_lkr, status) "
        "VALUES ('', 'Laptop', 100, 'OPEN')",
        "INSERT INTO auctions (auction_id, item_name, starting_price_lkr, status) "
        "VALUES ('A1', '', 100, 'OPEN')",
        "INSERT INTO auctions (auction_id, item_name, starting_price_lkr, status) "
        "VALUES ('A1', 'Laptop', 0, 'OPEN')",
        "INSERT INTO auctions (auction_id, item_name, starting_price_lkr, status) "
        "VALUES ('A1', 'Laptop', 100, 'INVALID')",
    ],
)
def test_schema_rejects_invalid_values(database: Path, statement: str) -> None:
    with closing(sqlite3.connect(database)) as conn:
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute(statement)


_BIDDER_ID = "a82f91bc-87e6-4b86-9244-d2d2eab00948"


@pytest.mark.parametrize(
    "highest",
    [
        (150, _BIDDER_ID, None),
        (None, _BIDDER_ID, "Bob"),
        (150, None, "Bob"),
        (None, None, "Bob"),
        (150, None, None),
        (None, _BIDDER_ID, None),
        (99, _BIDDER_ID, "Bob"),
        (150, "legacy-id", "Bob"),
        (150, _BIDDER_ID.replace("a", "g", 1), "Bob"),
        (150, _BIDDER_ID, ""),
        (150, _BIDDER_ID, " \t\n"),
    ],
)
def test_highest_bid_rejects_partial_or_invalid_values(database: Path, highest: tuple) -> None:
    with closing(sqlite3.connect(database)) as conn:
        with pytest.raises(sqlite3.IntegrityError):
            conn.execute("INSERT INTO auctions VALUES ('A1', 'Laptop', 100, 'OPEN', ?, ?, ?)", highest)


@pytest.mark.parametrize("highest", [(None, None, None), (100, _BIDDER_ID, "Bob")])
def test_highest_bid_accepts_absent_or_complete_values(database: Path, highest: tuple) -> None:
    with closing(sqlite3.connect(database)) as conn, conn:
        conn.execute("INSERT INTO auctions VALUES ('A1', 'Laptop', 100, 'OPEN', ?, ?, ?)", highest)
        row = conn.execute(
            "SELECT highest_bid_lkr, highest_bidder_id, highest_bidder_name FROM auctions"
        ).fetchone()
        assert row == highest


@pytest.mark.parametrize(
    ("insert", "params"),
    [
        ("INSERT INTO processed_requests VALUES ('request-1', ?)", ()),
        ("INSERT INTO applied_results VALUES (?, ?)", (b"result",)),
    ],
)
def test_foreign_keys_reject_orphans_and_protect_log_rows(
    database: Path, insert: str, params: tuple
) -> None:
    storage = SQLiteStorage.open(database)
    with storage._connection() as conn:
        with pytest.raises(sqlite3.IntegrityError, match="FOREIGN KEY"):
            conn.execute(insert, (1, *params))
        conn.execute("INSERT INTO raft_log VALUES (1, 1, 0, 'create', X'01')")
        conn.execute(insert, (1, *params))
        with pytest.raises(sqlite3.IntegrityError, match="FOREIGN KEY"):
            conn.execute("DELETE FROM raft_log WHERE log_index = 1")


def test_processed_requests_require_unique_original_index(database: Path) -> None:
    storage = SQLiteStorage.open(database)
    with storage._connection() as conn:
        conn.execute("INSERT INTO raft_log VALUES (1, 1, 0, 'create', X'01')")
        conn.execute("INSERT INTO processed_requests VALUES ('request-1', 1)")
        with pytest.raises(sqlite3.IntegrityError, match="UNIQUE"):
            conn.execute("INSERT INTO processed_requests VALUES ('request-2', 1)")


def test_connection_settings_and_lock_timeout(database: Path) -> None:
    storage = SQLiteStorage.open(database, timeout_seconds=0.125)
    for _ in range(2):
        with storage._connection() as conn:
            assert conn.execute("PRAGMA journal_mode").fetchone() == ("wal",)
            assert conn.execute("PRAGMA synchronous").fetchone() == (2,)  # FULL
            assert conn.execute("PRAGMA foreign_keys").fetchone() == (1,)
            assert conn.execute("PRAGMA busy_timeout").fetchone() == (125,)

    no_wait = SQLiteStorage.open(database, timeout_seconds=0)
    with closing(sqlite3.connect(database)) as writer:
        writer.execute("BEGIN IMMEDIATE")
        with pytest.raises(StorageError, match="locked"):
            with no_wait._connection() as conn:
                conn.execute("BEGIN IMMEDIATE")


@pytest.mark.parametrize("version", [0, 2])
def test_open_rejects_unsupported_versions(database: Path, version: int) -> None:
    with closing(sqlite3.connect(database)) as conn:
        conn.execute(f"PRAGMA user_version = {version}")
    with pytest.raises(StorageError, match=f"schema version {version}"):
        SQLiteStorage.open(database)
    with closing(sqlite3.connect(database)) as conn:
        assert conn.execute("PRAGMA user_version").fetchone() == (version,)


@pytest.mark.parametrize("table", ["hard_state", "replication_progress"])
def test_open_rejects_missing_singleton_without_reseeding(database: Path, table: str) -> None:
    with closing(sqlite3.connect(database)) as conn, conn:
        conn.execute(f"DELETE FROM {table}")
    with pytest.raises(StorageError, match=rf"{table} singleton"):
        SQLiteStorage.open(database)
    with closing(sqlite3.connect(database)) as conn:
        assert conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone() == (0,)


def test_open_rejects_missing_table(database: Path) -> None:
    with closing(sqlite3.connect(database)) as conn:
        conn.execute("DROP TABLE applied_results")
    with pytest.raises(StorageError, match="applied_results"):
        SQLiteStorage.open(database)


def test_open_rejects_non_strict_table(database: Path) -> None:
    with closing(sqlite3.connect(database)) as conn, conn:
        conn.execute("DROP TABLE applied_results")
        conn.execute("CREATE TABLE applied_results (log_index INTEGER PRIMARY KEY, result_payload BLOB)")
    with pytest.raises(StorageError, match="required STRICT tables"):
        SQLiteStorage.open(database)


def test_open_does_not_change_an_existing_non_wal_database(database: Path) -> None:
    with closing(sqlite3.connect(database)) as conn:
        assert conn.execute("PRAGMA journal_mode = DELETE").fetchone() == ("delete",)
    with pytest.raises(StorageError, match="Expected WAL"):
        SQLiteStorage.open(database)
    with closing(sqlite3.connect(database)) as conn:
        assert conn.execute("PRAGMA journal_mode").fetchone() == ("delete",)


@pytest.mark.parametrize("database_state", ["valid", "wrong-version", "non-wal", "missing"])
def test_direct_construction_cannot_bypass_lifecycle(tmp_path: Path, database_state: str) -> None:
    path = tmp_path / "node" / "auction.sqlite3"
    if database_state != "missing":
        SQLiteStorage.create(path)
        with closing(sqlite3.connect(path)) as conn:
            if database_state == "wrong-version":
                conn.execute("PRAGMA user_version = 2")
            if database_state == "non-wal":
                assert conn.execute("PRAGMA journal_mode = DELETE").fetchone() == ("delete",)

    storage = SQLiteStorage(path)
    with pytest.raises(StorageError, match=r"SQLiteStorage\.create\(\).*SQLiteStorage\.open\(\)"):
        storage.load_hard_state()
    with pytest.raises(StorageError, match=r"SQLiteStorage\.create\(\).*SQLiteStorage\.open\(\)"):
        storage.advance_commit(0)
    if database_state == "missing":
        assert not path.parent.exists()


def test_open_rejects_invalid_progress_above_tail(database: Path) -> None:
    with closing(sqlite3.connect(database)) as conn, conn:
        conn.execute("UPDATE replication_progress SET commit_index = 1")
    with pytest.raises(StorageError, match="Invalid replication progress"):
        SQLiteStorage.open(database)


def test_open_rejects_integrity_failure(database: Path) -> None:
    with closing(sqlite3.connect(database)) as conn, conn:
        conn.execute("PRAGMA ignore_check_constraints = ON")
        conn.execute("UPDATE hard_state SET current_term = -1")
    with pytest.raises(StorageError, match="Integrity check"):
        SQLiteStorage.open(database)


def test_open_rejects_existing_foreign_key_violation(database: Path) -> None:
    with closing(sqlite3.connect(database)) as conn, conn:
        conn.execute("PRAGMA foreign_keys = OFF")
        conn.execute("INSERT INTO applied_results VALUES (1, X'01')")
    with pytest.raises(StorageError, match="Foreign key check"):
        SQLiteStorage.open(database)


def test_open_rejects_non_database_file_without_overwriting_it(tmp_path: Path) -> None:
    path = tmp_path / "corrupt.sqlite3"
    path.write_bytes(b"not a SQLite database" * 10)
    with pytest.raises(StorageError):
        SQLiteStorage.open(path)
    assert path.read_bytes() == b"not a SQLite database" * 10


def test_failed_initialization_rolls_back_schema_seed_rows_and_version(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "auction.sqlite3"
    connect = sqlite3.connect
    connections = []

    def connect_with_commit_failure(*args, **kwargs):
        conn = connect(*args, **kwargs)
        connections.append(conn)

        def authorize(action, argument, *_):
            if action == sqlite3.SQLITE_TRANSACTION and argument == "COMMIT":
                return sqlite3.SQLITE_DENY
            return sqlite3.SQLITE_OK

        conn.set_authorizer(authorize)
        return conn

    with monkeypatch.context() as patch:
        patch.setattr(sqlite3, "connect", connect_with_commit_failure)
        with pytest.raises(StorageError, match="not authorized"):
            SQLiteStorage.create(path)
    assert len(connections) == 1
    with pytest.raises(sqlite3.ProgrammingError, match="closed"):
        connections[0].execute("SELECT 1")

    with closing(connect(path)) as conn:
        assert conn.execute("SELECT name FROM sqlite_schema WHERE type = 'table'").fetchall() == []
        assert conn.execute("PRAGMA user_version").fetchone() == (0,)
    with pytest.raises(StorageError, match="schema version 0"):
        SQLiteStorage.open(path)
    with pytest.raises(StorageError, match=r"SQLiteStorage\.open\(\)"):
        SQLiteStorage(path).load_hard_state()


def test_lifecycle_closes_connections_on_success_and_failed_validation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "auction.sqlite3"
    connect = sqlite3.connect
    connections = []

    def track_connection(*args, **kwargs):
        conn = connect(*args, **kwargs)
        connections.append(conn)
        return conn

    monkeypatch.setattr(sqlite3, "connect", track_connection)
    SQLiteStorage.create(path)
    SQLiteStorage.open(path)
    with closing(connect(path)) as conn:
        conn.execute("PRAGMA user_version = 2")
    with pytest.raises(StorageError, match="schema version 2"):
        SQLiteStorage.open(path)
    assert len(connections) == 3
    for conn in connections:
        with pytest.raises(sqlite3.ProgrammingError, match="closed"):
            conn.execute("SELECT 1")
    # Windows also enforces this cleanup at the file-handle level.
    path.unlink()
