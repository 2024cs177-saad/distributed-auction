"""File-backed tests for applying one committed entry per durable transaction."""

from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
import sqlite3
from threading import Barrier, Event

import pytest

from proto import auction_pb2 as auction
from proto import cluster_pb2 as cluster
from src.contracts import (
    AuctionSnapshot, AuctionTransaction, HardState, LogProgress, RecordedRequest, StorageError,
)
from src.storage import SQLiteStorage

_BIDDER = "a82f91bc-87e6-4b86-9244-d2d2eab00948"


class CallbackMachine:
    """A test script, not a production auction state machine."""

    def __init__(
        self, script: Callable[[cluster.LogEntry, AuctionTransaction], auction.ClientResult | None]
    ) -> None:
        self._script = script

    def apply(self, entry: cluster.LogEntry, transaction: AuctionTransaction) -> auction.ClientResult | None:
        return self._script(entry, transaction)


@pytest.fixture
def path(tmp_path: Path) -> Path:
    return tmp_path / "n1" / "auction.sqlite3"


@pytest.fixture
def storage(path: Path) -> SQLiteStorage:
    return SQLiteStorage.create(path)


def bid(index: int, request_id: str = "r1", amount: int = 60_000) -> cluster.LogEntry:
    return cluster.LogEntry(
        log_index=index, term=1, logical_clock=index,
        bid=auction.BidRequest(
            request_id=request_id, auction_id="A001", amount_lkr=amount,
            bidder_id=_BIDDER, bidder_name="Bob",
        ),
    )


def noop(index: int) -> cluster.LogEntry:
    return cluster.LogEntry(log_index=index, term=1, no_op=cluster.NoOp())


def laptop(amount: int = 60_000) -> auction.Auction:
    return auction.Auction(
        auction_id="A001", item_name="Laptop", starting_price_lkr=50_000,
        status=auction.AUCTION_STATUS_OPEN, highest_bid_lkr=amount,
        highest_bidder_id=_BIDDER, highest_bidder_name="Bob",
    )


def outcome(entry: cluster.LogEntry, code: int) -> auction.ClientResult:
    command = getattr(entry, entry.WhichOneof("command"))
    return auction.ClientResult(
        code=code, request_id=command.request_id, committed_log_index=entry.log_index
    )


def accept(entry: cluster.LogEntry, transaction: AuctionTransaction) -> auction.ClientResult:
    snapshot = laptop(entry.bid.amount_lkr)
    snapshot.highest_bidder_id = entry.bid.bidder_id
    snapshot.highest_bidder_name = entry.bid.bidder_name
    response = outcome(entry, auction.RESULT_CODE_OK)
    response.auction.CopyFrom(snapshot)
    transaction.put_auction(snapshot)
    transaction.put_request(entry.bid.request_id, RecordedRequest(entry.bid, response))
    return response


def unexpected_call(entry: cluster.LogEntry, transaction: AuctionTransaction) -> None:
    pytest.fail(f"Uncommitted or already applied index {entry.log_index} reached the state machine")


def table_counts(path: Path) -> tuple[int, ...]:
    with closing(sqlite3.connect(path)) as conn:
        return tuple(conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
                     for table in ("auctions", "processed_requests", "applied_results"))


def test_no_work_does_not_invoke_state_machine_or_apply_uncommitted_entry(
    storage: SQLiteStorage, path: Path
) -> None:
    machine = CallbackMachine(unexpected_call)
    assert storage.apply_next_committed(machine) is None
    storage.append_local(bid(1))
    with closing(sqlite3.connect(path)) as conn, conn:
        conn.execute("""
            CREATE TRIGGER reject_progress_update BEFORE UPDATE ON replication_progress
            BEGIN SELECT RAISE(ABORT, 'no work must not write'); END
        """)
    assert storage.apply_next_committed(machine) is None
    assert storage.progress() == LogProgress(1, 1, 0, 0)
    assert table_counts(path) == (0, 0, 0)


def test_apply_accepted_mutation_once_and_preserve_log_hard_state_and_commit(
    storage: SQLiteStorage, path: Path
) -> None:
    entries = [bid(1), bid(2, "later")]
    state = HardState(2, "n2")
    storage.save_hard_state(state)
    storage.append_entries(entries)
    storage.advance_commit(1)
    assert storage.apply_next_committed(CallbackMachine(accept)) == 1

    reopened = SQLiteStorage.open(path)
    snapshot = laptop()
    expected = outcome(entries[0], auction.RESULT_CODE_OK)
    expected.auction.CopyFrom(snapshot)
    assert reopened.auction_snapshot("A001") == AuctionSnapshot(snapshot, 1)
    assert reopened.recorded_request("r1") == RecordedRequest(entries[0].bid, expected)
    assert reopened.result_at(1) == expected
    assert reopened.result_at(2) is None
    assert reopened.progress() == LogProgress(2, 1, 1, 1)
    assert reopened.entries_from(1, limit=2) == tuple(entries)
    assert reopened.load_hard_state() == state
    assert table_counts(path) == (1, 1, 1)
    assert reopened.apply_next_committed(CallbackMachine(unexpected_call)) is None


@pytest.mark.parametrize(("changes", "error", "message"), [
    ({"highest_bid_lkr": 70_000}, StorageError, "does not match the staged auction"),
    ({"highest_bidder_id": "3bb96a2e-7f74-4d00-9d5e-d783500016b7"},
     StorageError, "does not match the staged auction"),
    ({"highest_bidder_name": "Alice"}, StorageError, "does not match the staged auction"),
    ({"status": auction.AUCTION_STATUS_CLOSED}, StorageError, "does not match the staged auction"),
    (None, StorageError, "does not match the staged auction"),
    ({"auction_id": "wrong"}, ValueError, "does not match the mutation's auction"),
])
def test_inconsistent_success_rolls_back_auction_and_outcome(
    storage: SQLiteStorage, path: Path, changes: dict | None, error: type[Exception], message: str
) -> None:
    entries = (bid(1), bid(2, "next", 65_000))
    storage.append_entries(entries)
    storage.advance_commit(2)
    assert storage.apply_next_committed(CallbackMachine(accept)) == 1
    original = storage.recorded_request("r1")

    def inconsistent(entry: cluster.LogEntry, tx: AuctionTransaction) -> auction.ClientResult:
        tx.put_auction(laptop(65_000))
        response = outcome(entry, auction.RESULT_CODE_OK)
        response.auction.CopyFrom(laptop(65_000))
        if changes is None:
            for field in ("highest_bid_lkr", "highest_bidder_id", "highest_bidder_name"):
                response.auction.ClearField(field)
        else:
            for field, value in changes.items():
                setattr(response.auction, field, value)
        tx.put_request("next", RecordedRequest(entry.bid, response))
        return response

    with pytest.raises(error, match=message):
        storage.apply_next_committed(CallbackMachine(inconsistent))

    reopened = SQLiteStorage.open(path)
    assert reopened.auction_snapshot("A001") == AuctionSnapshot(laptop(), 1)
    assert reopened.progress() == LogProgress(2, 1, 2, 1)
    assert reopened.entries_from(1, limit=2) == entries
    assert reopened.recorded_request("r1") == original
    assert reopened.result_at(1) == original.result
    assert reopened.recorded_request("next") is None
    assert reopened.result_at(2) is None
    assert table_counts(path) == (1, 1, 1)
    assert reopened.apply_next_committed(CallbackMachine(accept)) == 2
    assert reopened.auction_snapshot("A001") == AuctionSnapshot(laptop(65_000), 2)


@pytest.mark.parametrize(("omit_row", "error", "message"), [
    (True, StorageError, "Missing staged auction"),
    (False, ValueError, "must include an auction snapshot"),
])
def test_success_requires_both_auction_row_and_result_snapshot(
    committed_bid: SQLiteStorage, path: Path, omit_row: bool, error: type[Exception], message: str
) -> None:
    def incomplete(entry: cluster.LogEntry, tx: AuctionTransaction) -> auction.ClientResult:
        response = outcome(entry, auction.RESULT_CODE_OK)
        if omit_row:
            response.auction.CopyFrom(laptop())
        else:
            tx.put_auction(laptop())
        tx.put_request("r1", RecordedRequest(entry.bid, response))
        return response

    with pytest.raises(error, match=message):
        committed_bid.apply_next_committed(CallbackMachine(incomplete))
    assert_bids_rolled_back(path)


def test_exact_retry_cannot_be_persisted_as_conflict(storage: SQLiteStorage, path: Path) -> None:
    retry = bid(2)
    retry.term = 2
    retry.logical_clock = 50
    retry.bid.MergeFromString(b"\xa0\x06\x01")  # Unknown protobuf field 100, varint 1.
    storage.append_entries([bid(1), retry])
    storage.advance_commit(2)
    assert storage.apply_next_committed(CallbackMachine(accept)) == 1
    original = storage.recorded_request("r1")

    with pytest.raises(StorageError, match="Exact retry cannot return ID_CONFLICT") as caught:
        storage.apply_next_committed(CallbackMachine(
            lambda entry, tx: outcome(entry, auction.RESULT_CODE_ID_CONFLICT)
        ))
    assert isinstance(caught.value.__cause__, ValueError)

    reopened = SQLiteStorage.open(path)
    assert reopened.progress() == LogProgress(2, 2, 2, 1)
    assert reopened.auction_snapshot("A001") == AuctionSnapshot(laptop(), 1)
    assert reopened.recorded_request("r1") == original
    assert reopened.result_at(1) == original.result
    assert reopened.result_at(2) is None
    assert table_counts(path) == (1, 1, 1)
    assert reopened.apply_next_committed(CallbackMachine(lambda entry, tx: tx.get_request("r1").result)) == 2
    assert reopened.result_at(2) == original.result
    assert reopened.result_at(2).committed_log_index == 1


def test_historical_retries_keep_original_snapshots_and_rejections(
    storage: SQLiteStorage, path: Path
) -> None:
    created = auction.Auction(
        auction_id="A001", item_name="Laptop", starting_price_lkr=50_000,
        status=auction.AUCTION_STATUS_OPEN,
    )
    alice = laptop(70_000)
    alice.highest_bidder_id = "3bb96a2e-7f74-4d00-9d5e-d783500016b7"
    alice.highest_bidder_name = "Alice"
    closed = auction.Auction()
    closed.CopyFrom(alice)
    closed.status = auction.AUCTION_STATUS_CLOSED
    entries = [
        cluster.LogEntry(log_index=1, term=1, create=auction.CreateRequest(
            request_id="create", auction_id="A001", item_name="Laptop", starting_price_lkr=50_000,
        )),
        bid(2), bid(3, "alice", 70_000), bid(4),
        cluster.LogEntry(log_index=5, term=1, close=auction.CloseRequest(
            request_id="close", auction_id="A001",
        )),
        bid(6), bid(7, "rejected", 75_000), bid(8, "rejected", 75_000),
    ]
    entries[2].bid.bidder_id = alice.highest_bidder_id
    entries[2].bid.bidder_name = alice.highest_bidder_name
    storage.append_entries(entries)
    storage.advance_commit(len(entries))

    def script(entry: cluster.LogEntry, tx: AuctionTransaction) -> auction.ClientResult:
        command = getattr(entry, entry.WhichOneof("command"))
        index = entry.log_index
        if index in (4, 6, 8):
            return tx.get_request(command.request_id).result
        if index in (2, 3):
            return accept(entry, tx)
        if index == 7:
            response = outcome(entry, auction.RESULT_CODE_AUCTION_CLOSED)
        else:
            snapshot = created if index == 1 else closed
            response = outcome(entry, auction.RESULT_CODE_OK)
            response.auction.CopyFrom(snapshot)
            tx.put_auction(snapshot)
        tx.put_request(command.request_id, RecordedRequest(command, response))
        return response

    machine = CallbackMachine(script)
    for index in range(1, len(entries) + 1):
        assert storage.apply_next_committed(machine) == index

    reopened = SQLiteStorage.open(path)
    assert reopened.result_at(1).auction == created
    assert not reopened.result_at(1).auction.HasField("highest_bid_lkr")
    assert reopened.result_at(3).auction == alice
    assert reopened.result_at(5).auction == closed
    assert reopened.auction_snapshot("A001") == AuctionSnapshot(closed, 8)
    bob = reopened.result_at(2)
    assert bob.auction == laptop()
    assert bob.committed_log_index == 2
    assert reopened.result_at(4) == reopened.result_at(6) == bob
    assert reopened.recorded_request("r1") == RecordedRequest(entries[1].bid, bob)
    rejected = reopened.result_at(7)
    assert rejected.code == auction.RESULT_CODE_AUCTION_CLOSED
    assert not rejected.HasField("auction")
    assert reopened.result_at(8) == rejected
    assert reopened.recorded_request("rejected").result == rejected


def test_repeated_application_preserves_originals_and_persists_later_outcomes(
    storage: SQLiteStorage, path: Path
) -> None:
    entries = [bid(1), bid(2, "low", 55_000), bid(3), bid(4, amount=65_000), noop(5)]
    storage.append_entries(entries)
    storage.advance_commit(5)
    seen = []

    def script(entry: cluster.LogEntry, tx: AuctionTransaction) -> auction.ClientResult | None:
        seen.append(entry.log_index)
        if entry.log_index == 1:
            return accept(entry, tx)
        if entry.log_index == 2:
            assert tx.get_auction("A001") == laptop()
            rejected = outcome(entry, auction.RESULT_CODE_BID_TOO_LOW)
            tx.put_request("low", RecordedRequest(entry.bid, rejected))
            return rejected
        if entry.log_index == 3:
            return tx.get_request("r1").result
        if entry.log_index == 4:
            return outcome(entry, auction.RESULT_CODE_ID_CONFLICT)
        assert entry.WhichOneof("command") == "no_op"
        return None

    machine = CallbackMachine(script)
    for index in range(1, 6):
        assert storage.apply_next_committed(machine) == index
        assert storage.progress() == LogProgress(5, 1, 5, index)
    assert seen == [1, 2, 3, 4, 5]
    assert storage.apply_next_committed(machine) is None
    assert storage.auction_snapshot("A001") == AuctionSnapshot(laptop(), 5)
    original = storage.result_at(1)
    assert storage.recorded_request("r1") == RecordedRequest(entries[0].bid, original)
    assert storage.recorded_request("low").result.code == auction.RESULT_CODE_BID_TOO_LOW
    assert storage.result_at(2) == storage.recorded_request("low").result
    assert storage.result_at(3) == original
    assert storage.result_at(3).committed_log_index == 1
    assert storage.result_at(4) == outcome(entries[3], auction.RESULT_CODE_ID_CONFLICT)
    assert storage.result_at(5) is None
    assert table_counts(path) == (1, 2, 4)
    assert storage.entries_from(1, limit=5) == tuple(entries)


def test_noop_only_advances_applied_index(storage: SQLiteStorage, path: Path) -> None:
    storage.append_local(noop(1))
    storage.advance_commit(1)

    def check_noop(entry: cluster.LogEntry, tx: AuctionTransaction) -> None:
        assert entry == noop(1)
        assert tx.get_auction("A001") is None

    assert storage.apply_next_committed(CallbackMachine(check_noop)) == 1
    assert storage.progress() == LogProgress(1, 1, 1, 1)
    assert storage.result_at(1) is None
    assert table_counts(path) == (0, 0, 0)


def assert_bids_rolled_back(path: Path) -> SQLiteStorage:
    reopened = SQLiteStorage.open(path)
    assert reopened.auction_snapshot("A001") == AuctionSnapshot(None, 0)
    assert reopened.recorded_request("r1") is None
    assert reopened.result_at(1) is None
    assert reopened.progress() == LogProgress(1, 1, 1, 0)
    assert reopened.entry_at(1) == bid(1)
    assert table_counts(path) == (0, 0, 0)
    return reopened


@pytest.fixture
def committed_bid(storage: SQLiteStorage) -> SQLiteStorage:
    storage.append_local(bid(1))
    storage.advance_commit(1)
    return storage


@pytest.mark.parametrize("stage", ["auction", "original-result"])
def test_application_exception_rolls_back_and_retry_succeeds(
    committed_bid: SQLiteStorage, path: Path, stage: str
) -> None:
    def fail(entry: cluster.LogEntry, tx: AuctionTransaction) -> None:
        if stage == "auction":
            tx.put_auction(laptop())
        else:
            accept(entry, tx)
        raise RuntimeError("injected application failure")

    with pytest.raises(RuntimeError, match="injected application failure"):
        committed_bid.apply_next_committed(CallbackMachine(fail))
    reopened = assert_bids_rolled_back(path)
    assert reopened.apply_next_committed(CallbackMachine(accept)) == 1
    assert reopened.auction_snapshot("A001") == AuctionSnapshot(laptop(), 1)


@pytest.mark.parametrize(("table", "operation", "when"), [
    ("auctions", "INSERT", "BEFORE"),
    ("processed_requests", "INSERT", "BEFORE"),
    ("replication_progress", "UPDATE", "BEFORE"),
    ("replication_progress", "UPDATE", "AFTER"),  # Last SQL write, just before commit.
])
def test_sql_failure_rolls_back_all_application_tables(
    committed_bid: SQLiteStorage, path: Path, table: str, operation: str, when: str
) -> None:
    with closing(sqlite3.connect(path)) as conn, conn:
        conn.execute(f"""
            CREATE TRIGGER fail_application {when} {operation} ON {table}
            BEGIN SELECT RAISE(ABORT, 'injected SQL failure'); END
        """)
    with pytest.raises(StorageError, match="injected SQL failure") as caught:
        committed_bid.apply_next_committed(CallbackMachine(accept))
    assert isinstance(caught.value.__cause__, sqlite3.Error)
    assert_bids_rolled_back(path)


def test_result_insert_failure_on_retry_preserves_previous_durable_state(
    committed_bid: SQLiteStorage, path: Path
) -> None:
    assert committed_bid.apply_next_committed(CallbackMachine(accept)) == 1
    original = committed_bid.recorded_request("r1")
    committed_bid.append_local(bid(2))
    committed_bid.advance_commit(2)
    with closing(sqlite3.connect(path)) as conn, conn:
        conn.execute("""
            CREATE TRIGGER fail_retry BEFORE INSERT ON applied_results
            WHEN NEW.log_index = 2
            BEGIN SELECT RAISE(ABORT, 'injected retry result failure'); END
        """)

    def replay(entry: cluster.LogEntry, tx: AuctionTransaction) -> auction.ClientResult:
        return tx.get_request(entry.bid.request_id).result

    with pytest.raises(StorageError, match="injected retry result failure"):
        committed_bid.apply_next_committed(CallbackMachine(replay))
    reopened = SQLiteStorage.open(path)
    assert reopened.recorded_request("r1") == original
    assert reopened.result_at(1) == original.result
    assert reopened.result_at(2) is None
    assert reopened.auction_snapshot("A001") == AuctionSnapshot(laptop(), 1)
    assert reopened.progress() == LogProgress(2, 1, 2, 1)
    assert table_counts(path) == (1, 1, 1)


def test_failed_update_preserves_existing_auction_and_first_outcome(
    committed_bid: SQLiteStorage, path: Path
) -> None:
    committed_bid.apply_next_committed(CallbackMachine(accept))
    original = committed_bid.recorded_request("r1")
    committed_bid.append_local(bid(2, "r2", 70_000))
    committed_bid.advance_commit(2)

    def abort_second_bid(entry: cluster.LogEntry, tx: AuctionTransaction) -> None:
        accept(entry, tx)
        assert tx.get_auction("A001") == laptop(70_000)
        raise RuntimeError("second bid aborted")

    with pytest.raises(RuntimeError, match="second bid aborted"):
        committed_bid.apply_next_committed(CallbackMachine(abort_second_bid))
    reopened = SQLiteStorage.open(path)
    assert reopened.auction_snapshot("A001") == AuctionSnapshot(laptop(), 1)
    assert reopened.recorded_request("r1") == original
    assert reopened.recorded_request("r2") is None
    assert reopened.result_at(2) is None
    assert reopened.progress() == LogProgress(2, 1, 2, 1)
    assert table_counts(path) == (1, 1, 1)


def test_failed_sqlite_commit_does_not_acknowledge_application(
    committed_bid: SQLiteStorage, path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    connect = sqlite3.connect
    commit_attempted = False

    def deny_commit(action: int, argument: str | None, *_: object) -> int:
        nonlocal commit_attempted
        if action == sqlite3.SQLITE_TRANSACTION and argument == "COMMIT":
            commit_attempted = True
            return sqlite3.SQLITE_DENY
        return sqlite3.SQLITE_OK

    def denied_connection(*args, **kwargs) -> sqlite3.Connection:
        conn = connect(*args, **kwargs)
        conn.set_authorizer(deny_commit)
        return conn

    with monkeypatch.context() as patch:
        patch.setattr(sqlite3, "connect", denied_connection)
        with pytest.raises(StorageError) as caught:
            committed_bid.apply_next_committed(CallbackMachine(accept))
    assert commit_attempted
    assert isinstance(caught.value.__cause__, sqlite3.Error)
    assert_bids_rolled_back(path)


@pytest.mark.parametrize(("scenario", "error"), [
    ("missing-outcome", "must return a ClientResult"),
    ("missing-original", "does not match its recorded original"),
    ("mismatched-outcome", "does not match its recorded original"),
    ("writes-then-rejects", "cannot modify auction state"),
])
def test_invalid_application_outcome_rolls_back(
    committed_bid: SQLiteStorage, path: Path, scenario: str, error: str
) -> None:
    def invalid(entry: cluster.LogEntry, tx: AuctionTransaction) -> auction.ClientResult | None:
        if scenario == "missing-original":
            return outcome(entry, auction.RESULT_CODE_BID_TOO_LOW)
        if scenario == "writes-then-rejects":
            tx.put_auction(laptop())
            rejected = outcome(entry, auction.RESULT_CODE_BID_TOO_LOW)
            tx.put_request("r1", RecordedRequest(entry.bid, rejected))
            return rejected
        accepted = accept(entry, tx)
        if scenario == "missing-outcome":
            return None
        accepted.message = "Different from the persisted result"
        return accepted

    with pytest.raises(StorageError, match=error):
        committed_bid.apply_next_committed(CallbackMachine(invalid))
    assert_bids_rolled_back(path)


def test_noop_with_client_result_does_not_advance_progress(storage: SQLiteStorage, path: Path) -> None:
    storage.append_local(noop(1))
    storage.advance_commit(1)
    machine = CallbackMachine(lambda entry, tx: auction.ClientResult(code=auction.RESULT_CODE_OK))
    with pytest.raises(StorageError, match="NoOp cannot return"):
        storage.apply_next_committed(machine)
    assert SQLiteStorage.open(path).progress() == LogProgress(1, 1, 1, 0)
    assert table_counts(path) == (0, 0, 0)


def test_caught_write_failure_still_aborts_application(
    committed_bid: SQLiteStorage, path: Path
) -> None:
    def suppress_error(entry: cluster.LogEntry, tx: AuctionTransaction) -> auction.ClientResult:
        try:
            tx.put_auction(auction.Auction())
        except StorageError:
            return accept(entry, tx)
        pytest.fail("Invalid write unexpectedly succeeded")

    with pytest.raises(StorageError, match="does not match the current"):
        committed_bid.apply_next_committed(CallbackMachine(suppress_error))
    assert_bids_rolled_back(path)


@pytest.mark.parametrize(("sql", "message"), [
    ("DELETE FROM raft_log WHERE log_index = 1", "Missing next committed log entry"),
    ("UPDATE raft_log SET command_payload = X'0A' WHERE log_index = 1", "Invalid persisted log entry"),
    ("UPDATE replication_progress SET commit_index = 3", "Invalid replication progress"),
])
def test_invalid_persisted_state_never_reaches_state_machine(
    storage: SQLiteStorage, path: Path, sql: str, message: str
) -> None:
    storage.append_entries([bid(1), noop(2)])
    storage.advance_commit(2)
    with closing(sqlite3.connect(path)) as conn, conn:
        conn.execute(sql)
    with pytest.raises(StorageError, match=message):
        storage.apply_next_committed(CallbackMachine(unexpected_call))
    with closing(sqlite3.connect(path)) as conn:
        assert conn.execute("SELECT last_applied FROM replication_progress").fetchone() == (0,)
    assert table_counts(path) == (0, 0, 0)


@pytest.mark.parametrize("committed", [1, 2])
def test_concurrent_applications_never_duplicate_or_skip_committed_entries(
    storage: SQLiteStorage, path: Path, committed: int
) -> None:
    storage.append_entries([bid(1), bid(2, "r2", 65_000)])
    storage.advance_commit(committed)
    ready = Barrier(2)
    seen = []

    def record(entry: cluster.LogEntry, tx: AuctionTransaction) -> auction.ClientResult:
        seen.append(entry.log_index)
        if entry.log_index == 2:
            assert tx.get_auction("A001") == laptop()
        return accept(entry, tx)

    def apply() -> int | None:
        node = SQLiteStorage.open(path)
        ready.wait(timeout=10)
        return node.apply_next_committed(CallbackMachine(record))

    with ThreadPoolExecutor(max_workers=2) as executor:
        futures = [executor.submit(apply) for _ in range(2)]
        returned = [future.result(timeout=15) for future in futures]
    assert sorted(index for index in returned if index is not None) == list(range(1, committed + 1))
    assert seen == list(range(1, committed + 1))
    assert SQLiteStorage.open(path).progress() == LogProgress(2, 1, committed, committed)
    assert table_counts(path) == (1, committed, committed)


def test_readers_do_not_see_partially_applied_bids(committed_bid: SQLiteStorage) -> None:
    staged = Event()
    finish = Event()

    def hold(entry: cluster.LogEntry, tx: AuctionTransaction) -> auction.ClientResult:
        accepted = accept(entry, tx)
        staged.set()
        assert finish.wait(timeout=10)
        return accepted

    with ThreadPoolExecutor(max_workers=1) as executor:
        writer = executor.submit(committed_bid.apply_next_committed, CallbackMachine(hold))
        try:
            assert staged.wait(timeout=10)
            assert committed_bid.auction_snapshot("A001") == AuctionSnapshot(None, 0)
            assert committed_bid.recorded_request("r1") is None
            assert committed_bid.result_at(1) is None
        finally:
            finish.set()
        assert writer.result(timeout=10) == 1
    assert committed_bid.auction_snapshot("A001") == AuctionSnapshot(laptop(), 1)
    assert committed_bid.recorded_request("r1").result == committed_bid.result_at(1)


@pytest.mark.parametrize("fail", [False, True])
def test_application_handles_cannot_escape_callback(committed_bid: SQLiteStorage, fail: bool) -> None:
    handles: list[AuctionTransaction] = []

    def capture(entry: cluster.LogEntry, tx: AuctionTransaction) -> auction.ClientResult:
        handles.append(tx)
        if fail:
            raise RuntimeError("application aborted")
        return accept(entry, tx)

    machine = CallbackMachine(capture)
    if fail:
        with pytest.raises(RuntimeError, match="application aborted"):
            committed_bid.apply_next_committed(machine)
    else:
        assert committed_bid.apply_next_committed(machine) == 1

    tx = handles[0]
    for operation in (
        lambda: tx.get_auction("A001"), lambda: tx.put_auction(laptop()),
        lambda: tx.get_request("r1"),
        lambda: tx.put_request("r1", RecordedRequest(bid(1).bid, outcome(bid(1), auction.RESULT_CODE_OK))),
    ):
        with pytest.raises(StorageError, match="transaction is closed"):
            operation()
