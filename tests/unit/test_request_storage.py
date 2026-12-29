"""File-backed tests for durable request and result records."""

from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from pathlib import Path
import sqlite3

import pytest

from proto import auction_pb2 as auction
from proto import cluster_pb2 as cluster
from src.contracts import AuctionTransaction, Mutation, RecordedRequest, StorageError
from src.storage import SQLiteStorage, _AuctionRows
from tests.integration.storage_scenarios import ScriptedMachine, accept_bid, bid as bid_entry

_BIDDER = "a82f91bc-87e6-4b86-9244-d2d2eab00948"


@pytest.fixture
def path(tmp_path: Path) -> Path:
    return tmp_path / "n1" / "auction.sqlite3"


@pytest.fixture
def storage(path: Path) -> SQLiteStorage:
    return SQLiteStorage.create(path)


@contextmanager
def application(storage: SQLiteStorage) -> Iterator[_AuctionRows]:
    with storage._connection() as conn, conn:
        conn.execute("BEGIN IMMEDIATE")
        yield _AuctionRows(conn)


def mark_applied(path: Path, index: int) -> None:
    # Test fixture only: the future application loop will own this update.
    with closing(sqlite3.connect(path)) as conn, conn:
        conn.execute("UPDATE replication_progress SET last_applied = ?", (index,))


def result(index: int, request_id: str = "r1", code: int = auction.RESULT_CODE_OK) -> auction.ClientResult:
    response = auction.ClientResult(
        request_id=request_id, committed_log_index=index, code=code, message="Original outcome"
    )
    if code == auction.RESULT_CODE_OK:
        response.auction.CopyFrom(auction.Auction(
            auction_id="A001", item_name="Laptop", starting_price_lkr=50_000,
            status=auction.AUCTION_STATUS_OPEN, highest_bid_lkr=60_000,
            highest_bidder_id=_BIDDER, highest_bidder_name="Bob",
        ))
    return response


def bid(request_id: str = "r1", price: int = 60_000) -> auction.BidRequest:
    return auction.BidRequest(
        request_id=request_id, auction_id="A001", bidder_id=_BIDDER,
        amount_lkr=price, bidder_name="Bob",
    )


@pytest.fixture
def bid_log(storage: SQLiteStorage) -> SQLiteStorage:
    storage.append_entries([
        cluster.LogEntry(log_index=1, term=1, bid=bid()),
        cluster.LogEntry(log_index=2, term=2, logical_clock=42, bid=bid()),
        cluster.LogEntry(log_index=3, term=2, bid=bid(price=65_000)),
        cluster.LogEntry(log_index=4, term=2, no_op=cluster.NoOp()),
    ])
    storage.advance_commit(4)
    return storage


def test_unknown_request_and_unapplied_results_are_absent(bid_log: SQLiteStorage) -> None:
    assert bid_log.recorded_request("missing") is None
    assert bid_log.result_at(1) is None
    assert bid_log.result_at(10) is None
    with application(bid_log) as rows:
        assert rows.get_request("missing") is None
        assert rows.get_result(1) is None


def test_public_lookup_rejects_original_above_applied_index(bid_log: SQLiteStorage) -> None:
    with application(bid_log) as rows:
        rows.put_request("r1", RecordedRequest(bid(), result(1)))

    assert bid_log.result_at(1) is None
    with pytest.raises(StorageError, match="original log index 1.*last_applied=0"):
        bid_log.recorded_request("r1")


@pytest.mark.parametrize(("sql", "message"), [
    ("DELETE FROM replication_progress", "replication_progress singleton"),
    ("UPDATE replication_progress SET commit_index = 5", "Invalid replication progress"),
])
def test_public_lookup_detects_invalid_progress(
    bid_log: SQLiteStorage, path: Path, sql: str, message: str
) -> None:
    with application(bid_log) as rows:
        rows.put_request("r1", RecordedRequest(bid(), result(1)))
    mark_applied(path, 1)
    with closing(sqlite3.connect(path)) as conn, conn:
        conn.execute(sql)

    for request_id in ("r1", "unknown"):
        with pytest.raises(StorageError, match=message):
            bid_log.recorded_request(request_id)


def test_public_lookup_checks_progress_in_the_request_snapshot(
    bid_log: SQLiteStorage, path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    expected = RecordedRequest(bid(), result(1))
    with application(bid_log) as rows:
        rows.put_request("r1", expected)

    get_request = _AuctionRows.get_request

    def read_then_commit_progress(rows: _AuctionRows, request_id: str) -> RecordedRequest | None:
        record = get_request(rows, request_id)
        assert record == expected
        # A second SQLite connection commits while the reader's snapshot is open.
        mark_applied(path, 1)
        return record

    with monkeypatch.context() as patch:
        patch.setattr(_AuctionRows, "get_request", read_then_commit_progress)
        with pytest.raises(StorageError, match="original log index 1.*last_applied=0"):
            bid_log.recorded_request("r1")

    assert SQLiteStorage.open(path).recorded_request("r1") == expected


@pytest.mark.parametrize(
    ("kind", "command", "code"),
    [
        ("create", auction.CreateRequest(
            request_id="r1", auction_id="A001", item_name="Laptop", starting_price_lkr=50_000
        ), auction.RESULT_CODE_ALREADY_EXISTS),
        ("bid", bid(), auction.RESULT_CODE_OK),
        ("close", auction.CloseRequest(request_id="r1", auction_id="A001"), auction.RESULT_CODE_NOT_FOUND),
    ],
)
def test_original_request_and_result_round_trip(
    storage: SQLiteStorage, path: Path, kind: str, command: Mutation, code: int
) -> None:
    log_entry = cluster.LogEntry(log_index=1, term=1, **{kind: command})
    storage.append_local(log_entry)
    storage.advance_commit(1)
    outcome = result(1, code=code)
    expected = RecordedRequest(command, outcome)
    input_payload = outcome.SerializeToString()
    with application(storage) as rows:
        rows.put_request("r1", expected)
        assert rows.get_request("r1") == expected
        assert rows.get_result(1) == outcome
    mark_applied(path, 1)
    reopened = SQLiteStorage.open(path)
    actual = reopened.recorded_request("r1")
    assert actual == expected
    assert reopened.result_at(1) == outcome
    assert outcome.SerializeToString() == input_payload
    if kind == "bid":
        assert actual.command.bidder_id == _BIDDER
        assert actual.command.HasField("bidder_name")
        assert actual.command.bidder_name == "Bob"
        assert actual.result.auction.HasField("highest_bidder_name")
    else:
        assert not actual.result.HasField("auction")


@pytest.mark.parametrize("code", [auction.RESULT_CODE_OK, auction.RESULT_CODE_BID_TOO_LOW])
def test_retry_reuses_original_outcome_and_conflict_has_its_own_index(
    bid_log: SQLiteStorage, path: Path, code: int
) -> None:
    first = result(1, code=code)
    conflict = result(3, code=auction.RESULT_CODE_ID_CONFLICT)
    with application(bid_log) as rows:
        rows.put_request("r1", RecordedRequest(bid(), first))
        rows.put_result(2, first)
        rows.put_result(3, conflict)
    mark_applied(path, 4)

    assert bid_log.recorded_request("r1") == RecordedRequest(bid(), first)
    assert bid_log.result_at(1) == bid_log.result_at(2) == first
    assert bid_log.result_at(2).committed_log_index == 1
    assert bid_log.result_at(3) == conflict
    assert bid_log.result_at(3).committed_log_index == 3
    assert bid_log.result_at(4) is None
    with closing(sqlite3.connect(path)) as conn:
        assert conn.execute("SELECT * FROM processed_requests").fetchall() == [("r1", 1)]


def test_exact_request_id_is_preserved(storage: SQLiteStorage) -> None:
    request_id = "  r'1/é  "
    command = bid(request_id)
    storage.append_local(cluster.LogEntry(log_index=1, term=1, bid=command))
    storage.advance_commit(1)
    with application(storage) as rows:
        rows.put_request(request_id, RecordedRequest(command, result(1, request_id)))
        assert rows.get_request(request_id).command == command
        assert rows.get_request(request_id.strip()) is None


def test_successful_bidless_snapshot_keeps_optional_fields_absent(
    storage: SQLiteStorage, path: Path
) -> None:
    command = auction.CreateRequest(
        request_id="r1", auction_id="A001", item_name="Laptop", starting_price_lkr=50_000
    )
    storage.append_local(cluster.LogEntry(log_index=1, term=1, create=command))
    storage.advance_commit(1)
    outcome = result(1)
    for field in ("highest_bid_lkr", "highest_bidder_id", "highest_bidder_name"):
        outcome.auction.ClearField(field)
    with application(storage) as rows:
        rows.put_request("r1", RecordedRequest(command, outcome))
    mark_applied(path, 1)
    detached = storage.result_at(1)
    assert detached == outcome
    assert detached.HasField("auction")
    assert not detached.auction.HasField("highest_bid_lkr")
    assert not detached.auction.HasField("highest_bidder_id")
    assert not detached.auction.HasField("highest_bidder_name")


def test_duplicate_mapping_and_result_never_overwrite_original(
    bid_log: SQLiteStorage, path: Path
) -> None:
    expected = RecordedRequest(bid(), result(1))
    with application(bid_log) as rows:
        rows.put_request("r1", expected)
        with pytest.raises(StorageError, match="UNIQUE"):
            rows.put_request("r1", RecordedRequest(bid(), result(2)))
        # The failed second mapping insert must undo its result insert.
        assert rows.get_result(2) is None
        rows.put_result(2, expected.result)
        with pytest.raises(StorageError, match="UNIQUE"):
            rows.put_result(2, expected.result)
    mark_applied(path, 2)
    assert bid_log.recorded_request("r1") == expected
    assert bid_log.result_at(2) == expected.result


def test_rejected_caller_relationships_leave_storage_unchanged(bid_log: SQLiteStorage) -> None:
    with application(bid_log) as rows:
        with pytest.raises(ValueError, match="request ID"):
            rows.put_request("other", RecordedRequest(bid("other"), result(1, "other")))
        with pytest.raises(ValueError, match="does not match the original"):
            rows.put_request("r1", RecordedRequest(bid(price=65_000), result(1)))
        with pytest.raises(ValueError, match="Missing.*log entry"):
            rows.put_request("r1", RecordedRequest(bid(), result(5)))
        with pytest.raises(ValueError, match="not a client mutation"):
            rows.put_request("r1", RecordedRequest(bid(), result(4)))
        with pytest.raises(ValueError, match="not a client mutation"):
            rows.put_result(4, result(4))
        assert rows.get_request("r1") is None


def test_later_results_must_preserve_original_or_have_conflict_index(bid_log: SQLiteStorage) -> None:
    original = result(1)
    with application(bid_log) as rows:
        with pytest.raises(ValueError, match="using put_request"):
            rows.put_result(2, original)
        rows.put_request("r1", RecordedRequest(bid(), original))
        with pytest.raises(ValueError, match="preserve"):
            rows.put_result(2, result(2))
        with pytest.raises(ValueError, match="preserve"):
            rows.put_result(3, original)
        with pytest.raises(ValueError, match="own log index"):
            rows.put_result(3, result(1, code=auction.RESULT_CODE_ID_CONFLICT))
        assert rows.get_result(2) is None
        assert rows.get_result(3) is None


@pytest.mark.parametrize("difference", ["auction_id", "command", "bidder_id", "name", "name-presence"])
def test_different_defined_payload_requires_conflict(
    storage: SQLiteStorage, path: Path, difference: str
) -> None:
    command = bid()
    later = cluster.LogEntry(log_index=2, term=1, bid=command)
    if difference == "auction_id":
        later.bid.auction_id = "A002"
    elif difference == "command":
        later.close.CopyFrom(auction.CloseRequest(request_id="r1", auction_id=command.auction_id))
    elif difference == "bidder_id":
        later.bid.bidder_id = "3bb96a2e-7f74-4d00-9d5e-d783500016b7"
    elif difference == "name":
        later.bid.bidder_name = "bob"
    else:
        # A legacy absent optional field and an explicitly present default differ.
        command.ClearField("bidder_name")
        later.bid.bidder_name = ""
    storage.append_entries([cluster.LogEntry(log_index=1, term=1, bid=command), later])
    storage.advance_commit(2)
    original = RecordedRequest(command, result(1, code=auction.RESULT_CODE_NOT_FOUND))
    conflict = result(2, code=auction.RESULT_CODE_ID_CONFLICT)
    with application(storage) as rows:
        rows.put_request("r1", original)
        with pytest.raises(ValueError, match="preserve the original command and result"):
            rows.put_result(2, original.result)
        rows.put_result(2, conflict)
    mark_applied(path, 2)

    reopened = SQLiteStorage.open(path)
    assert reopened.result_at(2) == conflict
    assert reopened.result_at(1) == original.result
    assert reopened.recorded_request("r1") == original


@pytest.mark.parametrize("code", [
    auction.RESULT_CODE_UNSPECIFIED, auction.RESULT_CODE_INVALID_INPUT,
    auction.RESULT_CODE_STILL_OPEN, auction.RESULT_CODE_NO_BIDS,
    auction.RESULT_CODE_NOT_LEADER, auction.RESULT_CODE_NO_QUORUM, auction.RESULT_CODE_RETRY, 99,
])
def test_non_mutation_or_transient_results_are_rejected(bid_log: SQLiteStorage, code: int) -> None:
    with application(bid_log) as rows:
        with pytest.raises(ValueError, match="completed mutation outcome"):
            rows.put_request("r1", RecordedRequest(bid(), result(1, code=code)))


@pytest.mark.parametrize(("field", "value", "message"), [
    ("request_id", None, "request ID"),
    ("committed_log_index", None, "outcome index"),
    ("committed_log_index", 0, "outcome index"),
    ("committed_log_index", 2**63, "outcome index"),
    ("auction", None, "auction snapshot"),
    ("known_leader_id", "", "leader hint"),
])
def test_original_outcome_fields_are_validated(
    bid_log: SQLiteStorage, field: str, value, message: str
) -> None:
    invalid = result(1)
    if value is None:
        invalid.ClearField(field)
    else:
        setattr(invalid, field, value)
    with application(bid_log) as rows:
        with pytest.raises(ValueError, match=message):
            rows.put_request("r1", RecordedRequest(bid(), invalid))


@pytest.mark.parametrize("index", [0, -1, True, 1.0, "1", 2**63])
def test_result_index_arguments_must_be_positive_sqlite_integers(storage: SQLiteStorage, index) -> None:
    with pytest.raises(ValueError, match="result index"):
        storage.result_at(index)
    with application(storage) as rows:
        with pytest.raises(ValueError, match="result index"):
            rows.get_result(index)
        with pytest.raises(ValueError, match="result index"):
            rows.put_result(index, result(1))


@pytest.mark.parametrize("request_id", ["", " \t", "\u2003", 7])
def test_invalid_request_id(storage: SQLiteStorage, request_id) -> None:
    error = TypeError if isinstance(request_id, int) else ValueError
    with pytest.raises(error, match="request ID"):
        storage.recorded_request(request_id)
    with application(storage) as rows:
        with pytest.raises(error, match="request ID"):
            rows.put_request(request_id, RecordedRequest(bid(), result(1)))


@pytest.mark.parametrize(("index", "request_id", "message"), [
    (12, "r1", "Missing.*log entry"),
    (1, "r1", "Missing original applied result"),
    (4, "r1", "not a client mutation"),
    (1, "wrong", "request ID"),
])
def test_corrupt_request_mapping_is_not_treated_as_unknown(
    bid_log: SQLiteStorage, path: Path, index: int, request_id: str, message: str
) -> None:
    with closing(sqlite3.connect(path)) as conn, conn:
        conn.execute("PRAGMA foreign_keys = OFF")
        conn.execute("INSERT INTO processed_requests VALUES (?, ?)", (request_id, index))
        if request_id == "wrong":
            conn.execute("INSERT INTO applied_results VALUES (1, ?)", (result(1).SerializeToString(),))
    with pytest.raises(StorageError, match=message):
        bid_log.recorded_request(request_id)


@pytest.mark.parametrize(("payload", "message"), [
    (b"\x0a", "Malformed applied result"),
    (b"", "completed mutation outcome"),
    (result(2).SerializeToString(), "own log index"),
])
def test_corrupt_result_bytes_or_semantics_raise_storage_error(
    bid_log: SQLiteStorage, path: Path, payload: bytes, message: str
) -> None:
    with closing(sqlite3.connect(path)) as conn, conn:
        conn.execute("INSERT INTO processed_requests VALUES ('r1', 1)")
        conn.execute("INSERT INTO applied_results VALUES (1, ?)", (payload,))
    mark_applied(path, 1)
    with pytest.raises(StorageError, match=message) as caught:
        bid_log.result_at(1)
    assert caught.value.__cause__ is not None


def test_missing_result_for_applied_mutation_is_corruption(bid_log: SQLiteStorage, path: Path) -> None:
    mark_applied(path, 1)
    with pytest.raises(StorageError, match="Missing result for applied mutation"):
        bid_log.result_at(1)


@pytest.mark.parametrize("kind", ["mutation", "no-op", "orphaned-result"])
def test_missing_applied_log_entry_is_corruption(storage: SQLiteStorage, path: Path, kind: str) -> None:
    entries = [bid_entry(i, f"bid-{i}", 60_000 + i) for i in range(1, 4)]
    if kind == "no-op":
        entries[1] = cluster.LogEntry(log_index=2, term=2, no_op=cluster.NoOp())

    def apply(entry: cluster.LogEntry, tx: AuctionTransaction) -> auction.ClientResult | None:
        if entry.WhichOneof("command") == "no_op":
            return None
        return accept_bid(entry, tx)

    storage.append_entries(entries)
    storage.advance_commit(3)
    machine = ScriptedMachine(apply)
    for index in range(1, 4):
        assert storage.apply_next_committed(machine) == index
    original = storage.recorded_request("bid-2")
    if kind == "no-op":
        assert original is None and storage.result_at(2) is None
    else:
        assert original is not None and storage.result_at(2) == original.result
    progress = storage.progress()

    with closing(sqlite3.connect(path)) as conn:
        conn.execute("PRAGMA foreign_keys = OFF")
        with conn:
            conn.execute("DELETE FROM processed_requests WHERE original_log_index = 2")
            if kind != "orphaned-result":
                conn.execute("DELETE FROM applied_results WHERE log_index = 2")
            conn.execute("DELETE FROM raft_log WHERE log_index = 2")
        before = tuple(conn.iterdump())

        message = (
            "Missing original or applied log entry at index 2"
            if kind == "orphaned-result" else "Missing applied log entry at index 2"
        )
        with pytest.raises(StorageError, match=message):
            storage.result_at(2)
        assert storage.progress() == progress
        assert tuple(conn.iterdump()) == before

    reopen_error = "Foreign key check failed" if kind == "orphaned-result" else "not contiguous"
    with pytest.raises(StorageError, match=reopen_error):
        SQLiteStorage.open(path)


def test_failed_mapping_insert_rolls_back_only_the_request_operation(
    bid_log: SQLiteStorage, path: Path
) -> None:
    with closing(sqlite3.connect(path)) as conn, conn:
        conn.execute("""
            CREATE TRIGGER deny_mapping BEFORE INSERT ON processed_requests
            BEGIN SELECT RAISE(ABORT, 'injected mapping failure'); END
        """)

    with application(bid_log) as rows:
        with pytest.raises(StorageError, match="injected mapping failure") as caught:
            rows.put_request("r1", RecordedRequest(bid(), result(1)))
        assert isinstance(caught.value.__cause__, sqlite3.Error)
        assert rows.get_result(1) is None
        assert rows.get_request("r1") is None
    assert bid_log.recorded_request("r1") is None
    with closing(sqlite3.connect(path)) as conn:
        assert conn.execute("SELECT COUNT(*) FROM applied_results").fetchone() == (0,)


def test_outer_rollback_removes_request_and_result(bid_log: SQLiteStorage) -> None:
    with pytest.raises(RuntimeError, match="application aborted"):
        with application(bid_log) as rows:
            rows.put_request("r1", RecordedRequest(bid(), result(1)))
            assert rows.get_result(1) == result(1)
            raise RuntimeError("application aborted")
    assert bid_log.recorded_request("r1") is None
    with application(bid_log) as rows:
        assert rows.get_result(1) is None


def test_request_operations_require_active_transaction(bid_log: SQLiteStorage) -> None:
    with bid_log._connection() as conn:
        rows = _AuctionRows(conn)
        with pytest.raises(StorageError, match="active transaction"):
            rows.put_request("r1", RecordedRequest(bid(), result(1)))
        with pytest.raises(StorageError, match="active transaction"):
            rows.get_request("r1")
        with pytest.raises(StorageError, match="active transaction"):
            rows.put_result(2, result(1))
        with pytest.raises(StorageError, match="active transaction"):
            rows.get_result(1)


def test_writes_leave_auctions_progress_and_log_unchanged_and_are_node_local(
    bid_log: SQLiteStorage, tmp_path: Path
) -> None:
    independent = SQLiteStorage.create(tmp_path / "n2" / "auction.sqlite3")
    original_progress = bid_log.progress()
    entries = bid_log.entries_from(1, limit=10)
    with application(bid_log) as rows:
        rows.put_request("r1", RecordedRequest(bid(), result(1)))
        rows.put_result(2, result(1))
    assert bid_log.progress() == original_progress
    assert bid_log.entries_from(1, limit=10) == entries
    assert bid_log.auction_snapshot("A001").auction is None
    assert independent.recorded_request("r1") is None
    assert bid_log.result_at(1) is None  # Raw staged results do not imply application.


def test_returned_messages_are_detached(bid_log: SQLiteStorage, path: Path) -> None:
    with application(bid_log) as rows:
        rows.put_request("r1", RecordedRequest(bid(), result(1)))
    mark_applied(path, 1)
    stored = bid_log.recorded_request("r1")
    stored.command.bidder_name = "Changed"
    stored.result.auction.highest_bidder_name = "Changed"
    lookup = bid_log.result_at(1)
    lookup.ClearField("auction")
    assert bid_log.recorded_request("r1") == RecordedRequest(bid(), result(1))
    assert bid_log.result_at(1) == result(1)


def test_reader_sees_neither_uncommitted_mapping_nor_uncommitted_result(
    bid_log: SQLiteStorage,
) -> None:
    def read() -> tuple[RecordedRequest | None, auction.ClientResult | None]:
        with bid_log._connection() as conn, conn:
            conn.execute("BEGIN")
            rows = _AuctionRows(conn)
            return rows.get_request("r1"), rows.get_result(1)

    expected = RecordedRequest(bid(), result(1))
    with ThreadPoolExecutor(max_workers=1) as executor:
        class Machine:
            def apply(self, entry: cluster.LogEntry, tx: AuctionTransaction) -> auction.ClientResult:
                assert entry.log_index == 1
                tx.put_auction(expected.result.auction)
                tx.put_request("r1", expected)
                assert tx.get_request("r1") == expected
                assert executor.submit(read).result(timeout=10) == (None, None)
                return expected.result

        assert bid_log.apply_next_committed(Machine()) == 1
    assert bid_log.recorded_request("r1") == expected
