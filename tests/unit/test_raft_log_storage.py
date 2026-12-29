"""File-backed tests for local log durability and transaction isolation."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
import sqlite3
from threading import Barrier, Event

import pytest

from proto import auction_pb2 as auction
from proto import cluster_pb2 as cluster
from src.contracts import StorageError
from src.storage import SQLiteStorage


@pytest.fixture
def path(tmp_path: Path) -> Path:
    return tmp_path / "n1" / "auction.sqlite3"


@pytest.fixture
def storage(path: Path) -> SQLiteStorage:
    return SQLiteStorage.create(path)


def noop(index: int, term: int = 1, clock: int = 0) -> cluster.LogEntry:
    return cluster.LogEntry(log_index=index, term=term, logical_clock=clock, no_op=cluster.NoOp())


def snapshot(storage: SQLiteStorage) -> tuple[cluster.LogEntry, ...]:
    return storage.entries_from(1, limit=20)


@pytest.fixture
def populated(storage: SQLiteStorage, path: Path) -> SQLiteStorage:
    storage.append_entries([noop(1), noop(2), noop(3, 2), noop(4, 2), noop(5, 3)])
    # Phase 2A.4 will own changes to replication progress.
    with closing(sqlite3.connect(path)) as conn, conn:
        conn.execute("UPDATE replication_progress SET commit_index = 3, last_applied = 2")
    return storage


def test_empty_log(storage: SQLiteStorage) -> None:
    assert storage.last_log_position() == (0, 0)
    assert storage.term_at(0) == 0
    assert storage.term_at(1) is None
    assert storage.entry_at(1) is None
    assert snapshot(storage) == ()


_BIDDER_ID = "a82f91bc-87e6-4b86-9244-d2d2eab00948"


@pytest.mark.parametrize(
    ("kind", "command"),
    [
        ("create", auction.CreateRequest(
            request_id="r1", auction_id="A1", item_name="Laptop", starting_price_lkr=50_000
        )),
        ("bid", auction.BidRequest(
            request_id="r2", auction_id="A1", bidder_id=_BIDDER_ID,
            amount_lkr=60_000, bidder_name="Bob"
        )),
        ("close", auction.CloseRequest(request_id="r3", auction_id="A1")),
        ("no_op", cluster.NoOp()),
    ],
)
def test_round_trip_stores_only_inner_command_and_preserves_metadata(
    storage: SQLiteStorage, path: Path, kind, command
) -> None:
    entry = cluster.LogEntry(log_index=1, term=4, logical_clock=321, **{kind: command})
    storage.append_local(entry)

    with closing(sqlite3.connect(path)) as conn:
        row = conn.execute(
            "SELECT log_index, term, logical_clock, command_type, command_payload FROM raft_log"
        ).fetchone()
    assert row == (1, 4, 321, kind, command.SerializeToString())
    if kind == "no_op":
        assert row[-1] == b""

    decoded = SQLiteStorage.open(path).entry_at(1)
    assert decoded == entry
    assert decoded.WhichOneof("command") == kind
    if kind == "bid":
        assert decoded.bid.bidder_id == _BIDDER_ID
        assert decoded.bid.HasField("bidder_name")
        assert decoded.bid.bidder_name == "Bob"


def test_optional_presence_and_returned_objects_are_independent(storage: SQLiteStorage) -> None:
    bid = auction.BidRequest(request_id="r1", bidder_id=_BIDDER_ID)
    absent = cluster.LogEntry(log_index=1, term=1, bid=bid)
    bid.bidder_name = ""  # Wire presence is preserved; business validation is not done here.
    present = cluster.LogEntry(log_index=2, term=1, bid=bid)
    storage.append_entries([absent, present])

    first, second = snapshot(storage)
    assert not first.bid.HasField("bidder_name")
    assert second.bid.HasField("bidder_name")
    first.bid.bidder_id = "changed in memory"
    second.bid.ClearField("bidder_name")
    assert snapshot(storage) == (absent, present)


def test_retrieval_is_ordered_bounded_and_uses_original_terms(storage: SQLiteStorage) -> None:
    storage.append_local(noop(1, 1, 20))
    storage.append_entries([noop(2, 2, 20), noop(3, 2, 12), noop(4, 3, 44)])
    assert storage.last_log_position() == (4, 3)
    assert storage.term_at(2) == 2
    assert storage.term_at(5) is None
    assert storage.entry_at(5) is None
    assert storage.entries_from(2, limit=2) == (noop(2, 2, 20), noop(3, 2, 12))
    assert storage.entries_from(5, limit=3) == ()


@pytest.mark.parametrize("invalid", [-1, True, 1.0, "1", 2**63])
def test_index_and_limit_validation(storage: SQLiteStorage, invalid) -> None:
    with pytest.raises(ValueError):
        storage.entry_at(invalid)
    with pytest.raises(ValueError):
        storage.term_at(invalid)
    with pytest.raises(ValueError):
        storage.entries_from(invalid, limit=1)
    with pytest.raises(ValueError):
        storage.entries_from(1, limit=invalid)
    with pytest.raises(ValueError):
        storage.truncate_suffix(invalid)


def test_zero_is_only_a_term_sentinel(storage: SQLiteStorage) -> None:
    assert storage.term_at(0) == 0
    with pytest.raises(ValueError):
        storage.entry_at(0)
    with pytest.raises(ValueError):
        storage.entries_from(0, limit=1)
    with pytest.raises(ValueError):
        storage.entries_from(1, limit=0)
    with pytest.raises(ValueError):
        storage.truncate_suffix(0)


@pytest.mark.parametrize(
    "entries",
    [
        (noop(0),),
        (noop(1),),
        (noop(3),),
        (noop(2, 2), noop(2, 2)),
        (noop(2, 2), noop(4, 2)),
        (noop(2, 1),),
        (noop(2, 3), noop(3, 2)),
        (noop(2, 0),),
        (noop(2**63),),
        (noop(2, 2**63),),
        (noop(2, 2, 2**63),),
        (cluster.LogEntry(log_index=2, term=2),),
        (cluster.LogEntry(log_index=2, term=2, bid=auction.BidRequest()),),
    ],
)
def test_invalid_append_leaves_the_log_unchanged(
    storage: SQLiteStorage, entries: tuple[cluster.LogEntry, ...]
) -> None:
    original = noop(1, 2)
    storage.append_local(original)
    with pytest.raises(ValueError):
        storage.append_entries(entries)
    assert snapshot(storage) == (original,)


def test_first_entry_must_start_at_one(storage: SQLiteStorage) -> None:
    with pytest.raises(ValueError, match="index 1"):
        storage.append_local(noop(2))
    assert snapshot(storage) == ()


@pytest.mark.parametrize(
    ("kind", "payload"),
    [("bid", b"\x0a"), ("close", b""), ("no_op", b"\x08\x01"), ("unknown", b"")],
)
def test_corrupt_rows_raise_storage_error(
    storage: SQLiteStorage, path: Path, kind: str, payload: bytes
) -> None:
    with closing(sqlite3.connect(path)) as conn, conn:
        conn.execute("PRAGMA ignore_check_constraints = ON")
        conn.execute("INSERT INTO raft_log VALUES (1, 1, 0, ?, ?)", (kind, payload))
    for read in (lambda: storage.entry_at(1), lambda: snapshot(storage)):
        with pytest.raises(StorageError, match="index 1") as caught:
            read()
        assert caught.value.__cause__ is not None


def test_range_does_not_hide_log_gaps(storage: SQLiteStorage, path: Path) -> None:
    storage.append_entries([noop(1), noop(2), noop(3)])
    with closing(sqlite3.connect(path)) as conn, conn:
        conn.execute("DELETE FROM raft_log WHERE log_index = 2")
    with pytest.raises(StorageError, match="Gap.*index 2"):
        snapshot(storage)


@pytest.mark.parametrize("missing_index", [1, 2, 4], ids=["first", "committed", "uncommitted"])
def test_open_rejects_log_gaps_without_changing_data(
    populated: SQLiteStorage, path: Path, missing_index: int
) -> None:
    with closing(sqlite3.connect(path)) as conn, conn:
        conn.execute("UPDATE hard_state SET current_term = 7, voted_for = 'n2'")
        conn.execute("DELETE FROM raft_log WHERE log_index = ?", (missing_index,))
        log_before = conn.execute("SELECT * FROM raft_log ORDER BY log_index").fetchall()

    with pytest.raises(StorageError, match="Raft log.*contiguous"):
        SQLiteStorage.open(path)

    with closing(sqlite3.connect(path)) as conn:
        assert conn.execute("SELECT * FROM raft_log ORDER BY log_index").fetchall() == log_before
        assert conn.execute("SELECT * FROM hard_state").fetchall() == [(1, 7, "n2")]
        assert conn.execute("SELECT * FROM replication_progress").fetchall() == [(1, 3, 2)]


@pytest.mark.parametrize("end", [4, 7])
def test_replace_suffix_preserves_prefix_and_progress(
    populated: SQLiteStorage, path: Path, end: int
) -> None:
    prefix = snapshot(populated)[:3]
    replacement = tuple(noop(index, 4, 17) for index in range(4, end + 1))
    with populated.log_write_transaction() as log:
        assert log.term_at(3) == 2
        assert log.entries_from(4, limit=2) == (noop(4, 2), noop(5, 3))
        log.replace_suffix(4, replacement)
    assert snapshot(populated) == prefix + replacement
    with closing(sqlite3.connect(path)) as conn:
        assert conn.execute("SELECT commit_index, last_applied FROM replication_progress").fetchone() == (3, 2)


@pytest.mark.parametrize("index", [1, 3])
def test_committed_entries_cannot_be_truncated_or_replaced(populated: SQLiteStorage, index: int) -> None:
    before = snapshot(populated)
    with pytest.raises(ValueError, match="committed"):
        populated.truncate_suffix(index)
    with pytest.raises(ValueError, match="committed"):
        populated.replace_suffix(index, [noop(index, 6)])
    assert snapshot(populated) == before


def test_only_explicit_truncation_removes_uncommitted_rows(populated: SQLiteStorage) -> None:
    before = snapshot(populated)
    populated.append_entries(())
    with pytest.raises(ValueError, match="explicit deletion"):
        populated.replace_suffix(4, ())
    assert snapshot(populated) == before
    populated.truncate_suffix(4)
    assert snapshot(populated) == before[:3]


@pytest.mark.parametrize(
    ("index", "entries"),
    [
        (7, [noop(7, 4)]),  # Gap after existing tail.
        (4, [noop(5, 4)]),  # Incorrect starting index.
        (4, [noop(4, 4), noop(6, 4)]),
        (4, [noop(4, 1)]),  # Term regresses across preserved boundary.
        (4, [noop(4, 4), cluster.LogEntry(log_index=5, term=4)]),
    ],
)
def test_invalid_replacement_keeps_original_suffix(populated: SQLiteStorage, index, entries) -> None:
    before = snapshot(populated)
    with pytest.raises(ValueError):
        populated.replace_suffix(index, entries)
    assert snapshot(populated) == before


def install_insert_failure(path: Path, index: int) -> None:
    with closing(sqlite3.connect(path)) as conn, conn:
        conn.execute(f"""
            CREATE TRIGGER fail_insert BEFORE INSERT ON raft_log
            WHEN NEW.log_index = {index}
            BEGIN SELECT RAISE(ABORT, 'injected insertion failure'); END
        """)


def test_batch_rolls_back_after_sql_failure(storage: SQLiteStorage, path: Path) -> None:
    storage.append_local(noop(1))
    install_insert_failure(path, 3)
    with pytest.raises(StorageError, match="injected") as caught:
        storage.append_entries([noop(2), noop(3), noop(4)])
    assert isinstance(caught.value.__cause__, sqlite3.Error)
    assert snapshot(SQLiteStorage.open(path)) == (noop(1),)


@pytest.mark.parametrize("failure", ["trigger-rollback", "sqlite-full"])
def test_caught_engine_rollback_makes_log_context_fail(
    storage: SQLiteStorage, path: Path, monkeypatch: pytest.MonkeyPatch, failure: str
) -> None:
    storage.append_local(noop(1))
    storage.advance_commit(1)
    connect = sqlite3.connect
    opened = []
    failing_entry = noop(3)

    if failure == "trigger-rollback":
        expected_code = sqlite3.SQLITE_CONSTRAINT_TRIGGER
        with closing(connect(path)) as conn, conn:
            conn.execute("""
                CREATE TRIGGER abort_log BEFORE INSERT ON raft_log
                WHEN NEW.log_index = 3
                BEGIN SELECT RAISE(ROLLBACK, 'injected outer rollback'); END
            """)
    else:
        expected_code = sqlite3.SQLITE_FULL
        failing_entry = cluster.LogEntry(
            log_index=3, term=1,
            create=auction.CreateRequest(
                request_id="r3", auction_id="A001", item_name="x" * 200_000, starting_price_lkr=1,
            ),
        )

    def tracked_connection(*args, **kwargs) -> sqlite3.Connection:
        conn = connect(*args, **kwargs)
        opened.append(conn)
        if failure == "sqlite-full":
            (pages,) = conn.execute("PRAGMA page_count").fetchone()
            assert conn.execute(f"PRAGMA max_page_count = {pages}").fetchone() == (pages,)
        return conn

    with monkeypatch.context() as patch:
        patch.setattr(sqlite3, "connect", tracked_connection)
        with pytest.raises(StorageError, match="ended before commit"):
            with storage.log_write_transaction() as log:
                log.append_entries([noop(2)])
                assert log.last_log_position() == (2, 1)
                with pytest.raises(StorageError) as caught:
                    log.append_entries([failing_entry])
                cause = caught.value.__cause__
                assert isinstance(cause, sqlite3.Error)
                assert cause.sqlite_errorcode == expected_code
                assert len(opened) == 1 and not opened[0].in_transaction
                with pytest.raises(StorageError, match="no longer active"):
                    log.append_entries([noop(2)])
                with pytest.raises(StorageError, match="no longer active"):
                    log.advance_commit(2)
                with pytest.raises(StorageError, match="no longer active"):
                    log.advance_commit(1)  # A repeated notification must not acknowledge a lost scope.
                with pytest.raises(StorageError, match="no longer active"):
                    log.progress()

    with pytest.raises(sqlite3.ProgrammingError, match="closed"):
        opened[0].execute("SELECT 1")

    reopened = SQLiteStorage.open(path)
    assert snapshot(reopened) == (noop(1),)
    assert reopened.progress().commit_index == 1
    assert reopened.progress().last_applied == 0
    reopened.append_local(noop(2))
    assert snapshot(reopened) == (noop(1), noop(2))


def test_caught_statement_failure_keeps_earlier_staged_work_committable(
    storage: SQLiteStorage, path: Path
) -> None:
    storage.append_local(noop(1))
    storage.advance_commit(1)
    install_insert_failure(path, 3)

    with storage.log_write_transaction() as log:
        log.append_entries([noop(2)])
        with pytest.raises(StorageError, match="injected insertion failure") as caught:
            log.append_entries([noop(3)])
        assert caught.value.__cause__.sqlite_errorcode == sqlite3.SQLITE_CONSTRAINT_TRIGGER
        assert log.entries_from(1, limit=3) == (noop(1), noop(2))
        log.advance_commit(2)

    reopened = SQLiteStorage.open(path)
    assert snapshot(reopened) == (noop(1), noop(2))
    assert reopened.progress().commit_index == 2
    assert reopened.progress().last_applied == 0


def test_failed_replacement_restores_suffix_even_if_failure_is_caught_inside_transaction(
    populated: SQLiteStorage, path: Path
) -> None:
    before = snapshot(populated)
    install_insert_failure(path, 5)
    with populated.log_write_transaction() as log:
        with pytest.raises(StorageError, match="injected"):
            log.replace_suffix(4, [noop(4, 5), noop(5, 5)])
        assert log.entries_from(1, limit=20) == before
    assert snapshot(SQLiteStorage.open(path)) == before


def test_outer_transaction_exception_rolls_back_successful_suffix_change(
    populated: SQLiteStorage
) -> None:
    before = snapshot(populated)
    with pytest.raises(RuntimeError, match="cancel local work"):
        with populated.log_write_transaction() as log:
            log.truncate_suffix(4)
            raise RuntimeError("cancel local work")
    assert snapshot(populated) == before


def test_reopen_preserves_committed_and_uncommitted_entries_and_nodes_are_isolated(
    populated: SQLiteStorage, path: Path, tmp_path: Path
) -> None:
    bid = cluster.LogEntry(
        log_index=4, term=3, logical_clock=47,
        bid=auction.BidRequest(request_id="r4", bidder_id=_BIDDER_ID, bidder_name="Bob"),
    )
    populated.replace_suffix(4, [bid])
    other = SQLiteStorage.create(tmp_path / "n2" / "auction.sqlite3")
    other.append_local(noop(1, 7, 62))
    assert snapshot(SQLiteStorage.open(path)) == (noop(1), noop(2), noop(3, 2), bid)
    assert snapshot(other) == (noop(1, 7, 62),)


def test_competing_appends_cannot_overwrite_the_winner(storage: SQLiteStorage, path: Path) -> None:
    storage.append_local(noop(1))
    ready = Barrier(2)

    def compete(clock: int) -> cluster.LogEntry | None:
        writer = SQLiteStorage.open(path)
        entry = noop(2, 1, clock)
        ready.wait(timeout=10)
        try:
            writer.append_local(entry)
        except ValueError as exc:
            assert "sequential log index" in str(exc)
            return None
        return entry

    with ThreadPoolExecutor(max_workers=2) as executor:
        winners = [entry for entry in executor.map(compete, (10, 20)) if entry is not None]
    assert len(winners) == 1
    assert snapshot(storage) == (noop(1), winners[0])


def test_reader_cannot_see_first_insert_during_a_batch(
    storage: SQLiteStorage, path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    storage.append_local(noop(1))
    between_inserts = Event()
    resume_writer = Event()
    connect = sqlite3.connect

    def pause_before_second_entry() -> None:
        between_inserts.set()
        if not resume_writer.wait(timeout=10):
            raise TimeoutError("reader did not release the writer")

    with closing(connect(path)) as conn, conn:
        conn.execute("""
            CREATE TRIGGER pause_insert BEFORE INSERT ON raft_log
            WHEN NEW.log_index = 3
            BEGIN SELECT pause_before_second_entry(); END
        """)

    def connect_with_pause(*args, **kwargs) -> sqlite3.Connection:
        conn = connect(*args, **kwargs)
        conn.create_function("pause_before_second_entry", 0, pause_before_second_entry)
        return conn

    monkeypatch.setattr(sqlite3, "connect", connect_with_pause)
    with ThreadPoolExecutor(max_workers=1) as executor:
        write = executor.submit(storage.append_entries, [noop(2), noop(3)])
        try:
            assert between_inserts.wait(timeout=10)
            assert snapshot(storage) == (noop(1),)
        finally:
            resume_writer.set()
        write.result(timeout=10)
    assert snapshot(storage) == (noop(1), noop(2), noop(3))
