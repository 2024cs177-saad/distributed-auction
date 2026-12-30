"""File-backed tests for local commit and application watermarks."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
import sqlite3
from threading import Barrier, Event, get_ident

import pytest

from proto import auction_pb2 as auction
from proto import cluster_pb2 as cluster
from src.contracts import LogProgress, StorageError
from src.storage import SQLiteStorage, _RaftLog
from tests.integration.storage_scenarios import ScriptedMachine


@pytest.fixture
def path(tmp_path: Path) -> Path:
    return tmp_path / "n1" / "auction.sqlite3"


@pytest.fixture
def storage(path: Path) -> SQLiteStorage:
    return SQLiteStorage.create(path)


def entry(index: int, term: int = 1) -> cluster.LogEntry:
    return cluster.LogEntry(log_index=index, term=term, no_op=cluster.NoOp())


@pytest.fixture
def populated(storage: SQLiteStorage) -> SQLiteStorage:
    first = cluster.LogEntry(
        log_index=1, term=1,
        create=auction.CreateRequest(
            request_id="r1", auction_id="A1", item_name="Laptop", starting_price_lkr=100
        ),
    )
    storage.append_entries([first, *(entry(index, 1 if index <= 3 else 2) for index in range(2, 8))])
    return storage


def test_empty_progress_does_not_write(storage: SQLiteStorage, path: Path) -> None:
    # A reader does not require a write lock, even when a separate writer holds one.
    no_wait = SQLiteStorage.open(path, timeout_seconds=0)
    with closing(sqlite3.connect(path)) as conn:
        conn.execute("BEGIN IMMEDIATE")
        assert storage.progress() == LogProgress(0, 0, 0, 0)
        assert storage.validated_progress() == LogProgress(0, 0, 0, 0)
        no_wait.advance_commit(0)
    assert SQLiteStorage.open(path).progress() == LogProgress(0, 0, 0, 0)


def test_append_updates_only_the_stored_tail(storage: SQLiteStorage) -> None:
    storage.append_local(entry(1))
    assert storage.progress() == LogProgress(1, 1, 0, 0)
    storage.append_entries([entry(2, 3), entry(3, 4)])
    assert storage.progress() == LogProgress(3, 4, 0, 0)


def test_advance_commit_keeps_application_and_auction_data_unchanged(
    populated: SQLiteStorage, path: Path
) -> None:
    original = populated.entries_from(1, limit=7)
    populated.advance_commit(3)
    with closing(sqlite3.connect(path)) as conn, conn:
        conn.execute("UPDATE replication_progress SET last_applied = 2")
        conn.execute("INSERT INTO auctions VALUES ('A1', 'Laptop', 100, 'OPEN', NULL, NULL, NULL)")
        conn.execute("INSERT INTO processed_requests VALUES ('r1', 1)")
        conn.execute("INSERT INTO applied_results VALUES (1, X'01')")

    for target in (3, 5, 7, 7):
        populated.advance_commit(target)
        assert populated.progress() == LogProgress(7, 2, target, 2)

    assert populated.entries_from(1, limit=7) == original
    with closing(sqlite3.connect(path)) as conn:
        assert conn.execute("SELECT * FROM auctions").fetchall() == [
            ("A1", "Laptop", 100, "OPEN", None, None, None)
        ]
        assert conn.execute("SELECT * FROM processed_requests").fetchall() == [("r1", 1)]
        assert conn.execute("SELECT * FROM applied_results").fetchall() == [(1, b"\x01")]


@pytest.mark.parametrize(
    "target",
    [
        pytest.param(8, id="past-tail"),
        pytest.param(-1, id="negative"),
        pytest.param(True, id="true"),
        pytest.param(False, id="false"),
        pytest.param(5.0, id="float"),
        pytest.param("5", id="string"),
        pytest.param(2**63, id="overflow"),
    ],
)
def test_invalid_commit_targets_preserve_previous_progress(populated: SQLiteStorage, target) -> None:
    populated.advance_commit(3)
    with pytest.raises(ValueError):
        populated.advance_commit(target)
    assert populated.progress() == LogProgress(7, 2, 3, 0)


def test_empty_log_cannot_commit_a_positive_index(storage: SQLiteStorage) -> None:
    with pytest.raises(ValueError, match="tail"):
        storage.advance_commit(1)
    assert storage.progress() == LogProgress(0, 0, 0, 0)


def test_delayed_and_repeated_commit_requests_are_no_ops(
    populated: SQLiteStorage, path: Path
) -> None:
    populated.advance_commit(5)
    with closing(sqlite3.connect(path)) as conn, conn:
        conn.execute("UPDATE replication_progress SET last_applied = 3")
        conn.execute("""
            CREATE TRIGGER reject_progress_update BEFORE UPDATE ON replication_progress
            BEGIN SELECT RAISE(ABORT, 'a no-op must not write progress'); END
        """)

    expected = LogProgress(7, 2, 5, 3)
    for target in (4, 5, 2, 0):
        assert populated.advance_commit(target) is None
        assert populated.progress() == expected

    with populated.log_write_transaction() as log:
        for target in (4, 5, 0):
            assert log.advance_commit(target) is None
            assert log.progress() == expected
    assert SQLiteStorage.open(path).progress() == expected


def test_satisfied_commit_targets_do_not_acquire_the_writer(
    populated: SQLiteStorage, path: Path,
) -> None:
    populated.advance_commit(5)
    no_wait = SQLiteStorage.open(path, timeout_seconds=0)
    expected = LogProgress(7, 2, 5, 0)

    with closing(sqlite3.connect(path)) as writer:
        writer.execute("BEGIN IMMEDIATE")
        no_wait.advance_commit(5)
        no_wait.advance_commit(3)
        assert no_wait.progress() == expected

    assert SQLiteStorage.open(path).progress() == expected


def test_busy_commit_retry_is_durable_and_does_not_reapply_entries(path: Path) -> None:
    storage = SQLiteStorage.create(path, timeout_seconds=0)
    storage.append_entries((entry(1), entry(2)))
    storage.advance_commit(1)
    applied = []
    machine = ScriptedMachine(lambda log_entry, _: applied.append(log_entry.log_index))
    assert storage.apply_next_committed(machine) == 1

    with closing(sqlite3.connect(path)) as writer:
        writer.execute("BEGIN IMMEDIATE")
        # This uncommitted watermark must not allow a read-only success.
        writer.execute("UPDATE replication_progress SET commit_index = 2")
        with pytest.raises(StorageError) as caught:
            storage.advance_commit(2)
        assert isinstance(caught.value.__cause__, sqlite3.Error)
        assert caught.value.__cause__.sqlite_errorcode == sqlite3.SQLITE_BUSY
        assert storage.progress() == LogProgress(2, 1, 1, 1)

    storage.advance_commit(2)
    reopened = SQLiteStorage.open(path)
    assert reopened.progress() == LogProgress(2, 1, 2, 1)
    assert reopened.apply_next_committed(machine) == 2
    reopened.advance_commit(2)
    assert reopened.apply_next_committed(machine) is None
    assert applied == [1, 2]


def test_missing_progress_is_not_recreated(populated: SQLiteStorage, path: Path) -> None:
    with closing(sqlite3.connect(path)) as conn, conn:
        conn.execute("DELETE FROM replication_progress")
    with pytest.raises(StorageError, match="singleton"):
        populated.progress()
    with pytest.raises(StorageError, match="singleton"):
        populated.validated_progress()
    with pytest.raises(StorageError, match="singleton"):
        populated.advance_commit(0)
    with closing(sqlite3.connect(path)) as conn:
        assert conn.execute("SELECT * FROM replication_progress").fetchall() == []


@pytest.mark.parametrize(("committed", "applied"), [(-1, 0), (2, -1), (8, 3), (2, 3)])
def test_invalid_persisted_progress_is_not_repaired(
    populated: SQLiteStorage, path: Path, committed: int, applied: int
) -> None:
    with closing(sqlite3.connect(path)) as conn, conn:
        conn.execute("PRAGMA ignore_check_constraints = ON")
        conn.execute(
            "UPDATE replication_progress SET commit_index = ?, last_applied = ?",
            (committed, applied),
        )
    with pytest.raises(StorageError, match="Invalid replication progress"):
        populated.progress()
    with pytest.raises(StorageError, match="Invalid replication progress"):
        populated.validated_progress()
    with pytest.raises(StorageError, match="Invalid replication progress"):
        populated.advance_commit(7)
    with pytest.raises(StorageError, match="Invalid replication progress"):
        populated.advance_commit(0)
    with closing(sqlite3.connect(path)) as conn:
        assert conn.execute("SELECT commit_index, last_applied FROM replication_progress").fetchone() == (
            committed, applied
        )


@pytest.mark.parametrize("applied", [3, 5])
def test_reopen_distinguishes_applied_committed_unapplied_and_uncommitted(
    populated: SQLiteStorage, path: Path, applied: int
) -> None:
    populated.advance_commit(5)
    with closing(sqlite3.connect(path)) as conn, conn:
        conn.execute("UPDATE replication_progress SET last_applied = ?", (applied,))

    reopened = SQLiteStorage.open(path)
    progress = reopened.progress()
    assert progress == LogProgress(7, 2, 5, applied)
    assert reopened.validated_progress() == progress
    unapplied_count = progress.commit_index - progress.last_applied
    if unapplied_count:
        remaining = reopened.entries_from(progress.last_applied + 1, limit=unapplied_count)
        assert [item.log_index for item in remaining] == [4, 5]
    uncommitted = reopened.entries_from(progress.commit_index + 1, limit=7)
    assert [item.log_index for item in uncommitted] == [6, 7]


def test_failed_durable_commit_rolls_back_and_releases_writer_lock(
    populated: SQLiteStorage, path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    populated.advance_commit(2)
    connect = sqlite3.connect
    denied_commits = []

    def deny_commit(*args, **kwargs) -> sqlite3.Connection:
        conn = connect(*args, **kwargs)
        updating = False

        def authorize(action: int, argument: str | None, column: str | None, *_: object) -> int:
            nonlocal updating
            if action == sqlite3.SQLITE_UPDATE and (argument, column) == ("replication_progress", "commit_index"):
                updating = True
            # Allow the preliminary read to finish; fail the actual writer COMMIT.
            if updating and action == sqlite3.SQLITE_TRANSACTION and argument == "COMMIT":
                denied_commits.append(argument)
                return sqlite3.SQLITE_DENY
            return sqlite3.SQLITE_OK

        conn.set_authorizer(authorize)
        return conn

    with monkeypatch.context() as patch:
        patch.setattr(sqlite3, "connect", deny_commit)
        with pytest.raises(StorageError) as caught:
            populated.advance_commit(5)
    assert isinstance(caught.value.__cause__, sqlite3.Error)
    assert denied_commits == ["COMMIT"]

    reopened = SQLiteStorage.open(path, timeout_seconds=0)
    assert reopened.progress() == LogProgress(7, 2, 2, 0)
    reopened.advance_commit(4)
    assert SQLiteStorage.open(path).progress() == LogProgress(7, 2, 4, 0)


def test_reconcile_and_commit_on_one_connection(populated: SQLiteStorage, path: Path) -> None:
    populated.advance_commit(3)
    with closing(sqlite3.connect(path)) as conn, conn:
        conn.execute("UPDATE replication_progress SET last_applied = 2")

    with populated.log_write_transaction() as log:
        assert log.progress() == LogProgress(7, 2, 3, 2)
        with pytest.raises(ValueError, match="committed"):
            log.truncate_suffix(3)
        with pytest.raises(ValueError, match="committed"):
            log.replace_suffix(2, [entry(2, 3)])

        log.replace_suffix(4, [entry(4, 3), entry(5, 4)])
        assert log.progress() == LogProgress(5, 4, 3, 2)
        log.advance_commit(5)
        assert log.progress() == LogProgress(5, 4, 5, 2)

    assert populated.progress() == LogProgress(5, 4, 5, 2)


def test_outer_rollback_restores_both_log_and_progress(populated: SQLiteStorage) -> None:
    populated.advance_commit(3)
    with pytest.raises(RuntimeError, match="abandon reconciliation"):
        with populated.log_write_transaction() as log:
            log.replace_suffix(4, [entry(4, 3)])
            log.advance_commit(4)
            raise RuntimeError("abandon reconciliation")
    assert populated.progress() == LogProgress(7, 2, 3, 0)
    assert populated.entry_at(4) == entry(4, 2)


def test_concurrent_advances_never_overwrite_the_higher_commit(populated: SQLiteStorage) -> None:
    ready = Barrier(2)

    def advance(target: int) -> None:
        ready.wait(timeout=10)
        populated.advance_commit(target)

    with ThreadPoolExecutor(max_workers=2) as executor:
        assert list(executor.map(advance, (4, 6))) == [None, None]
    assert populated.progress() == LogProgress(7, 2, 6, 0)


def test_commit_rechecks_watermark_after_another_writer_advances(
    populated: SQLiteStorage, path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    other = SQLiteStorage.open(path)
    original_writer = populated.log_write_transaction

    def after_concurrent_commit():
        other.advance_commit(6)
        return original_writer()

    monkeypatch.setattr(populated, "log_write_transaction", after_concurrent_commit)
    populated.advance_commit(4)
    assert other.progress() == LogProgress(7, 2, 6, 0)


def test_commit_rechecks_tail_after_another_writer_truncates(
    populated: SQLiteStorage, path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    populated.advance_commit(3)
    other = SQLiteStorage.open(path)
    original_writer = populated.log_write_transaction

    def after_suffix_truncation():
        other.truncate_suffix(6)
        return original_writer()

    monkeypatch.setattr(populated, "log_write_transaction", after_suffix_truncation)
    with pytest.raises(ValueError, match="tail"):
        populated.advance_commit(6)
    assert other.progress() == LogProgress(5, 2, 3, 0)


@pytest.mark.parametrize("action", ["truncate", "replace"])
@pytest.mark.parametrize("commit_first", [True, False])
def test_commit_and_suffix_changes_share_a_writer_lock(
    populated: SQLiteStorage, action: str, commit_first: bool
) -> None:
    populated.advance_commit(3)
    challenger_ready = Event()

    def change_suffix(log) -> None:
        if action == "truncate":
            log.truncate_suffix(4)
        else:
            log.replace_suffix(4, [entry(4, 3)])

    def challenge() -> None:
        challenger_ready.set()
        if commit_first:
            with populated.log_write_transaction() as log:
                change_suffix(log)
        else:
            populated.advance_commit(5)

    with ThreadPoolExecutor(max_workers=1) as executor:
        with populated.log_write_transaction() as log:
            if commit_first:
                log.advance_commit(5)
            else:
                change_suffix(log)
            competing = executor.submit(challenge)
            assert challenger_ready.wait(timeout=10)
        with pytest.raises(ValueError, match="committed" if commit_first else "tail"):
            competing.result(timeout=10)

    if commit_first:
        expected = LogProgress(7, 2, 5, 0)
    elif action == "truncate":
        expected = LogProgress(3, 1, 3, 0)
    else:
        expected = LogProgress(4, 3, 3, 0)
    assert populated.progress() == expected


def test_progress_read_keeps_its_snapshot_when_a_writer_commits_between_queries(
    storage: SQLiteStorage, monkeypatch: pytest.MonkeyPatch
) -> None:
    storage.append_local(entry(1))
    reader_is_between_queries = Event()
    resume_reader = Event()
    connect = sqlite3.connect
    writer_thread = get_ident()

    def pause_at_tail_query(statement: str) -> None:
        if statement.startswith("SELECT log_index, term FROM raft_log"):
            reader_is_between_queries.set()
            resume_reader.wait(timeout=10)

    def connect_with_reader_pause(*args, **kwargs) -> sqlite3.Connection:
        conn = connect(*args, **kwargs)
        if get_ident() != writer_thread:
            conn.set_trace_callback(pause_at_tail_query)
        return conn

    monkeypatch.setattr(sqlite3, "connect", connect_with_reader_pause)
    with ThreadPoolExecutor(max_workers=1) as executor:
        old_read = executor.submit(storage.progress)
        try:
            assert reader_is_between_queries.wait(timeout=10)
            with storage.log_write_transaction() as log:
                log.append_entries([entry(2, 2), entry(3, 2)])
                log.advance_commit(2)
        finally:
            resume_reader.set()
        assert old_read.result(timeout=10) == LogProgress(1, 1, 0, 0)
    assert storage.progress() == LogProgress(3, 2, 2, 0)


@pytest.mark.parametrize("missing", [1, 2, 4], ids=["first", "committed", "uncommitted"])
def test_validated_progress_rejects_gaps_without_changing_data(
    populated: SQLiteStorage, path: Path, missing: int,
) -> None:
    populated.advance_commit(3)
    with closing(sqlite3.connect(path)) as conn, conn:
        conn.execute("DELETE FROM raft_log WHERE log_index = ?", (missing,))

    with closing(sqlite3.connect(path)) as conn:
        before = list(conn.iterdump())
        # The watermark and tail still agree; the checked read must find the gap.
        assert populated.progress() == LogProgress(7, 2, 3, 0)
        with pytest.raises(StorageError, match="Gap in persisted log through index 7"):
            populated.validated_progress()
        assert list(conn.iterdump()) == before


def test_validated_progress_checks_indexes_without_decoding_or_writing(
    populated: SQLiteStorage, path: Path,
) -> None:
    with closing(sqlite3.connect(path)) as conn:
        with conn:
            conn.execute("UPDATE raft_log SET command_payload = X'FF' WHERE log_index = 1")
        conn.execute("BEGIN IMMEDIATE")
        # A healthy index range can be read while a separate writer has the lock,
        # and payload damage is outside the scope of this check.
        assert populated.validated_progress() == LogProgress(7, 2, 0, 0)
        with pytest.raises(StorageError, match="Invalid persisted log entry at index 1"):
            populated.entries_from(1, limit=1)


def test_validated_progress_skips_empty_count_and_propagates_read_failure(
    storage: SQLiteStorage, monkeypatch: pytest.MonkeyPatch,
) -> None:
    connect = sqlite3.connect

    def authorize(action: int, _argument: str | None, function: str | None, *_: object) -> int:
        if action == sqlite3.SQLITE_FUNCTION and function == "count":
            return sqlite3.SQLITE_DENY
        return sqlite3.SQLITE_OK

    def deny_count(*args, **kwargs) -> sqlite3.Connection:
        conn = connect(*args, **kwargs)
        conn.set_authorizer(authorize)
        return conn

    with monkeypatch.context() as patch:
        patch.setattr(sqlite3, "connect", deny_count)
        assert storage.validated_progress() == LogProgress(0, 0, 0, 0)
        storage.append_local(entry(1))
        assert storage.progress() == LogProgress(1, 1, 0, 0)
        with pytest.raises(StorageError, match="not authorized") as caught:
            storage.validated_progress()
        assert isinstance(caught.value.__cause__, sqlite3.Error)
    assert storage.validated_progress() == LogProgress(1, 1, 0, 0)


def test_validated_progress_checks_continuity_in_the_progress_snapshot(
    populated: SQLiteStorage, path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    populated.advance_commit(3)
    require_contiguous_prefix = _RaftLog.require_contiguous_prefix

    def remove_entry_before_count(log: _RaftLog, through_index: int) -> None:
        # WAL permits this commit after the reader has observed its tail and watermarks.
        with closing(sqlite3.connect(path, timeout=0)) as writer, writer:
            assert writer.execute("DELETE FROM raft_log WHERE log_index = 2").rowcount == 1
        require_contiguous_prefix(log, through_index)

    with monkeypatch.context() as patch:
        patch.setattr(_RaftLog, "require_contiguous_prefix", remove_entry_before_count)
        assert populated.validated_progress() == LogProgress(7, 2, 3, 0)

    with pytest.raises(StorageError, match="Gap in persisted log through index 7"):
        populated.validated_progress()
