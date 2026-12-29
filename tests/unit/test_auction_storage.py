"""File-backed auction persistence and local snapshot tests."""

from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from pathlib import Path
import sqlite3
from threading import Event

import pytest

from proto import auction_pb2 as auction
from proto import cluster_pb2 as cluster
from src.contracts import AuctionSnapshot, LogProgress, StorageError
from src.storage import SQLiteStorage, _AuctionRows

_BIDDER = "A82F91BC-87E6-4B86-9244-D2D2EAB00948"
_OTHER_BIDDER = "3bb96a2e-7f74-4d00-9d5e-d783500016b7"
_BID_FIELDS = ("highest_bid_lkr", "highest_bidder_id", "highest_bidder_name")


@pytest.fixture
def path(tmp_path: Path) -> Path:
    return tmp_path / "n1" / "auction.sqlite3"


@pytest.fixture
def storage(path: Path) -> SQLiteStorage:
    return SQLiteStorage.create(path)


@contextmanager
def auction_write(storage: SQLiteStorage) -> Iterator[_AuctionRows]:
    # The future command application code will own this transaction.
    with storage._connection() as conn, conn:
        conn.execute("BEGIN IMMEDIATE")
        yield _AuctionRows(conn)


def laptop(**changes) -> auction.Auction:
    fields = dict(
        auction_id="A001", item_name="Laptop", starting_price_lkr=50_000,
        status=auction.AUCTION_STATUS_OPEN,
    )
    fields.update(changes)
    return auction.Auction(**fields)


def with_bid(**changes) -> auction.Auction:
    fields = dict(highest_bid_lkr=60_000, highest_bidder_id=_BIDDER, highest_bidder_name="Bob")
    fields.update(changes)
    return laptop(**fields)


def set_up_progress(storage: SQLiteStorage, path: Path) -> None:
    storage.append_entries([
        cluster.LogEntry(log_index=index, term=1, no_op=cluster.NoOp()) for index in range(1, 5)
    ])
    storage.advance_commit(3)
    # Application of committed commands is outside this phase.
    with closing(sqlite3.connect(path)) as conn, conn:
        conn.execute("UPDATE replication_progress SET last_applied = 1")


def test_missing_auction_on_fresh_database(storage: SQLiteStorage) -> None:
    assert storage.auction_snapshot("missing") == AuctionSnapshot(None, 0)


def test_snapshot_uses_applied_index_for_present_and_missing_auctions(
    storage: SQLiteStorage, path: Path
) -> None:
    set_up_progress(storage, path)
    with auction_write(storage) as rows:
        rows.put_auction(laptop())
    assert storage.progress() == LogProgress(4, 1, 3, 1)
    assert storage.auction_snapshot("A001") == AuctionSnapshot(laptop(), 1)
    assert storage.auction_snapshot("absent") == AuctionSnapshot(None, 1)


@pytest.mark.parametrize(
    ("status", "stored_status"),
    [(auction.AUCTION_STATUS_OPEN, "OPEN"), (auction.AUCTION_STATUS_CLOSED, "CLOSED")],
)
def test_auction_without_bids_round_trips_nulls(
    storage: SQLiteStorage, path: Path, status: int, stored_status: str
) -> None:
    expected = laptop(status=status)
    with auction_write(storage) as rows:
        assert rows.get_auction(expected.auction_id) is None
        rows.put_auction(expected)
        assert rows.get_auction(expected.auction_id) == expected
    actual = storage.auction_snapshot(expected.auction_id).auction
    assert actual == expected
    assert all(not actual.HasField(field) for field in _BID_FIELDS)
    with closing(sqlite3.connect(path)) as conn:
        assert conn.execute(
            "SELECT status, highest_bid_lkr, highest_bidder_id, highest_bidder_name FROM auctions"
        ).fetchall() == [(stored_status, None, None, None)]


def test_upsert_preserves_full_uuid_name_and_optional_presence_after_reopen(
    storage: SQLiteStorage, path: Path
) -> None:
    original = laptop()
    with auction_write(storage) as rows:
        rows.put_auction(original)
    updated = with_bid(status=auction.AUCTION_STATUS_CLOSED)
    original_bytes = updated.SerializeToString()
    with auction_write(storage) as rows:
        rows.put_auction(updated)
    assert updated.SerializeToString() == original_bytes
    actual = SQLiteStorage.open(path).auction_snapshot(original.auction_id).auction
    assert actual == updated
    assert all(actual.HasField(field) for field in _BID_FIELDS)
    assert actual.highest_bidder_id == _BIDDER
    assert actual.highest_bidder_name == "Bob"
    with closing(sqlite3.connect(path)) as conn:
        assert conn.execute("SELECT COUNT(*) FROM auctions").fetchone() == (1,)


def test_bidder_names_need_not_be_unique(storage: SQLiteStorage) -> None:
    first = with_bid()
    second = with_bid(auction_id="A002", highest_bidder_id=_OTHER_BIDDER)
    with auction_write(storage) as rows:
        rows.put_auction(first)
        rows.put_auction(second)
    assert storage.auction_snapshot("A001").auction == first
    assert storage.auction_snapshot("A002").auction == second


def test_auction_ids_are_exact_strings(storage: SQLiteStorage) -> None:
    original = laptop(auction_id="  A'00/é  ", item_name="  Laptop  ")
    with auction_write(storage) as rows:
        rows.put_auction(original)
    assert storage.auction_snapshot(original.auction_id).auction == original
    assert storage.auction_snapshot(original.auction_id.strip()).auction is None


@pytest.mark.parametrize("price", [1, 2**63 - 1])
def test_positive_sqlite_price_boundaries(storage: SQLiteStorage, price: int) -> None:
    snapshot = with_bid(starting_price_lkr=price, highest_bid_lkr=price)
    with auction_write(storage) as rows:
        rows.put_auction(snapshot)
    assert storage.auction_snapshot("A001").auction == snapshot


@pytest.mark.parametrize(
    ("fields", "message"),
    [
        ({"auction_id": ""}, "auction ID"),
        ({"auction_id": " \t"}, "auction ID"),
        ({"item_name": ""}, "item name"),
        ({"item_name": "\u2003"}, "item name"),
        ({"status": auction.AUCTION_STATUS_UNSPECIFIED}, "status"),
        ({"status": 47}, "status"),
        ({"starting_price_lkr": 0}, "starting price"),
        ({"starting_price_lkr": -1}, "starting price"),
    ],
)
def test_invalid_base_fields_do_not_write(storage: SQLiteStorage, fields: dict, message: str) -> None:
    with auction_write(storage) as rows:
        with pytest.raises(ValueError, match=message):
            rows.put_auction(laptop(**fields))
    assert storage.auction_snapshot("A001").auction is None


@pytest.mark.parametrize("auction_id", ["", " \t", "\u2003"])
def test_snapshot_rejects_blank_id(storage: SQLiteStorage, auction_id: str) -> None:
    with pytest.raises(ValueError, match="auction ID"):
        storage.auction_snapshot(auction_id)


def test_wrong_argument_types_are_rejected(storage: SQLiteStorage) -> None:
    with pytest.raises(TypeError, match="auction ID"):
        storage.auction_snapshot(7)
    with auction_write(storage) as rows:
        with pytest.raises(TypeError, match="Auction snapshot"):
            rows.put_auction("not a message")


@pytest.mark.parametrize("absent_fields", [
    (_BID_FIELDS[0],), (_BID_FIELDS[1],), (_BID_FIELDS[2],),
    _BID_FIELDS[:2], _BID_FIELDS[1:], (_BID_FIELDS[0], _BID_FIELDS[2]),
])
def test_partial_bid_fields_are_rejected(storage: SQLiteStorage, absent_fields: tuple[str, ...]) -> None:
    snapshot = with_bid()
    for field in absent_fields:
        snapshot.ClearField(field)
    with auction_write(storage) as rows:
        with pytest.raises(ValueError, match="present or absent"):
            rows.put_auction(snapshot)


@pytest.mark.parametrize(
    ("changes", "message"),
    [
        ({"highest_bidder_id": ""}, "bidder ID"),
        ({"highest_bidder_id": "A82F91BC"}, "UUID"),
        ({"highest_bidder_id": _BIDDER.replace("-", "")}, "UUID"),
        ({"highest_bidder_name": ""}, "bidder name"),
        ({"highest_bidder_name": " \u2003"}, "bidder name"),
        ({"highest_bid_lkr": 0}, "highest bid"),
        ({"highest_bid_lkr": 49_999}, "highest bid"),
    ],
)
def test_invalid_highest_bid_leaves_existing_auction_unchanged(
    storage: SQLiteStorage, changes: dict, message: str
) -> None:
    with auction_write(storage) as rows:
        rows.put_auction(with_bid())
        with pytest.raises(ValueError, match=message):
            rows.put_auction(with_bid(**changes))
    assert storage.auction_snapshot("A001").auction == with_bid()


def test_caller_rollback_restores_previous_auction(storage: SQLiteStorage) -> None:
    with auction_write(storage) as rows:
        rows.put_auction(laptop())
    with pytest.raises(RuntimeError, match="application failed"):
        with auction_write(storage) as rows:
            rows.put_auction(with_bid())
            assert rows.get_auction("A001") == with_bid()
            raise RuntimeError("application failed")
    assert storage.auction_snapshot("A001").auction == laptop()


def test_expired_transaction_cannot_read_or_write_in_autocommit(storage: SQLiteStorage) -> None:
    with storage._connection() as conn:
        with conn:
            conn.execute("BEGIN IMMEDIATE")
            rows = _AuctionRows(conn)
        with pytest.raises(StorageError, match="active transaction"):
            rows.get_auction("A001")
        with pytest.raises(StorageError, match="active transaction"):
            rows.put_auction(laptop())
    assert storage.auction_snapshot("A001").auction is None


def test_node_databases_and_returned_protobufs_are_independent(
    storage: SQLiteStorage, tmp_path: Path
) -> None:
    other = SQLiteStorage.create(tmp_path / "n2" / "auction.sqlite3")
    with auction_write(storage) as rows:
        rows.put_auction(with_bid())
        local = rows.get_auction("A001")
        local.ClearField("highest_bid_lkr")
    returned = storage.auction_snapshot("A001").auction
    returned.highest_bidder_name = "Not Bob"
    assert storage.auction_snapshot("A001").auction == with_bid()
    assert other.auction_snapshot("A001") == AuctionSnapshot(None, 0)


@pytest.mark.parametrize("sql", [
    "UPDATE auctions SET status = 'PAUSED'",
    "UPDATE auctions SET item_name = '  '",
    "UPDATE auctions SET starting_price_lkr = 0",
    "UPDATE auctions SET highest_bidder_name = NULL",
    "UPDATE auctions SET highest_bidder_id = 'legacy-id'",
])
def test_corrupt_stored_auction_raises_storage_error(
    storage: SQLiteStorage, path: Path, sql: str
) -> None:
    with auction_write(storage) as rows:
        rows.put_auction(with_bid())
    with closing(sqlite3.connect(path)) as conn, conn:
        conn.execute("PRAGMA ignore_check_constraints = ON")
        conn.execute(sql)
    with pytest.raises(StorageError, match="Invalid persisted auction") as caught:
        storage.auction_snapshot("A001")
    assert isinstance(caught.value.__cause__, ValueError)


@pytest.mark.parametrize("sql", [
    "DELETE FROM replication_progress",
    "UPDATE replication_progress SET commit_index = 1",
    "UPDATE replication_progress SET last_applied = 1",
])
def test_missing_auction_does_not_hide_invalid_progress(
    storage: SQLiteStorage, path: Path, sql: str
) -> None:
    with closing(sqlite3.connect(path)) as conn, conn:
        conn.execute("PRAGMA ignore_check_constraints = ON")
        conn.execute(sql)
    with pytest.raises(StorageError, match="replication.progress"):
        storage.auction_snapshot("missing")


def test_auction_writes_do_not_change_progress_or_log(storage: SQLiteStorage, path: Path) -> None:
    set_up_progress(storage, path)
    before = storage.progress()
    log_entries = storage.entries_from(1, limit=10)
    with auction_write(storage) as rows:
        rows.put_auction(laptop())
        rows.put_auction(with_bid())
    assert storage.progress() == before
    assert storage.entries_from(1, limit=10) == log_entries


def test_snapshot_stays_consistent_during_application_commit(
    storage: SQLiteStorage, path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    set_up_progress(storage, path)
    with auction_write(storage) as rows:
        rows.put_auction(laptop())
    reader_at_auction_query = Event()
    resume_reader = Event()
    connect = sqlite3.connect

    def pause_before_read(statement: str) -> None:
        if "FROM auctions WHERE auction_id" in statement:
            reader_at_auction_query.set()
            resume_reader.wait(timeout=10)

    def pause_reader_connection(*args, **kwargs) -> sqlite3.Connection:
        conn = connect(*args, **kwargs)
        conn.set_trace_callback(pause_before_read)
        return conn

    with monkeypatch.context() as patch, ThreadPoolExecutor(max_workers=1) as executor:
        patch.setattr(sqlite3, "connect", pause_reader_connection)
        read = executor.submit(storage.auction_snapshot, "A001")
        try:
            assert reader_at_auction_query.wait(timeout=10)
            with closing(connect(path, isolation_level=None)) as conn, conn:
                conn.execute("BEGIN IMMEDIATE")
                _AuctionRows(conn).put_auction(with_bid())
                conn.execute("UPDATE replication_progress SET last_applied = 2")
        finally:
            resume_reader.set()
        assert read.result(timeout=10) == AuctionSnapshot(laptop(), 1)
    assert storage.auction_snapshot("A001") == AuctionSnapshot(with_bid(), 2)
