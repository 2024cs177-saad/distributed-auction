"""File-backed contract tests for the local replication facade."""

from contextlib import closing
from pathlib import Path
import sqlite3

import pytest

from proto import auction_pb2 as auction
from proto import cluster_pb2 as cluster
from src.contracts import AuctionTransaction, LogProgress, StorageError
from src.replication import SQLiteReplication
from src.storage import SQLiteStorage

_MAX_COUNTER = 2**63 - 1


class NoOpMachine:
    def apply(self, entry: cluster.LogEntry, transaction: AuctionTransaction) -> None:
        assert entry.WhichOneof("command") == "no_op"


@pytest.fixture
def path(tmp_path: Path) -> Path:
    return tmp_path / "node.sqlite3"


@pytest.fixture
def storage(path: Path) -> SQLiteStorage:
    return SQLiteStorage.create(path)


@pytest.fixture
def replication(storage: SQLiteStorage) -> SQLiteReplication:
    return SQLiteReplication(storage, NoOpMachine())


def noop(index: int, term: int = 1) -> cluster.LogEntry:
    return cluster.LogEntry(log_index=index, term=term, logical_clock=40 + index, no_op=cluster.NoOp())


def test_empty_log_progress_and_sentinel(replication: SQLiteReplication) -> None:
    assert replication.progress() == LogProgress(0, 0, 0, 0)
    assert replication.term_at(0) == 0
    assert replication.term_at(1) is None
    assert replication.matches_prefix(0, 0)
    assert not replication.matches_prefix(1, 1)


def test_prefix_matches_without_changing_persisted_state(
    replication: SQLiteReplication, path: Path
) -> None:
    entries = (noop(1), noop(2, 3))
    for entry in entries:
        replication.append_local(entry)
    replication.advance_commit(1)

    assert replication.term_at(1) == 1
    assert replication.term_at(2) == 3
    assert replication.term_at(3) is None
    assert replication.matches_prefix(0, 0)
    assert replication.matches_prefix(2, 3)
    assert not replication.matches_prefix(2, 1)
    assert not replication.matches_prefix(3, 3)

    reopened = SQLiteReplication(SQLiteStorage.open(path), NoOpMachine())
    assert reopened.progress() == LogProgress(2, 3, 1, 0)
    assert reopened.entries_from(1, limit=3) == entries


@pytest.mark.parametrize("counter", [-1, _MAX_COUNTER + 1, True, False, 1.5, "1"])
def test_invalid_prefix_counters(replication: SQLiteReplication, counter: object) -> None:
    with pytest.raises(ValueError, match="Prefix index"):
        replication.matches_prefix(counter, 1)
    with pytest.raises(ValueError, match="Prefix term"):
        replication.matches_prefix(1, counter)
    with pytest.raises(ValueError):
        replication.term_at(counter)


@pytest.mark.parametrize(("index", "term"), [(0, 1), (1, 0)])
def test_invalid_sentinel_pair(replication: SQLiteReplication, index: int, term: int) -> None:
    with pytest.raises(ValueError, match="sentinel"):
        replication.matches_prefix(index, term)


def test_maximum_counter_is_valid(replication: SQLiteReplication) -> None:
    replication.append_local(noop(1, _MAX_COUNTER))
    assert replication.matches_prefix(1, _MAX_COUNTER)
    assert not replication.matches_prefix(_MAX_COUNTER, _MAX_COUNTER)
    assert replication.term_at(_MAX_COUNTER) is None


def test_append_and_retrieve_detached_bounded_batch(replication: SQLiteReplication) -> None:
    legacy_bid = auction.BidRequest(
        request_id="bid-1", auction_id="A001",
        bidder_id="a82f91bc-87e6-4b86-9244-d2d2eab00948", amount_lkr=60_000,
    )
    named_bid = auction.BidRequest()
    named_bid.CopyFrom(legacy_bid)
    named_bid.request_id = "bid-2"
    named_bid.bidder_name = "Bob"
    entries = (
        noop(1),
        cluster.LogEntry(log_index=2, term=2, logical_clock=81, bid=legacy_bid),
        cluster.LogEntry(log_index=3, term=2, logical_clock=103, bid=named_bid),
    )
    for entry in entries:
        replication.append_local(entry)

    assert replication.progress() == LogProgress(3, 2, 0, 0)
    assert replication.entries_from(1, limit=2) == entries[:2]
    batch = replication.entries_from(2, limit=2)
    assert batch == entries[1:]
    assert not batch[0].bid.HasField("bidder_name")
    assert batch[1].bid.HasField("bidder_name")
    batch[1].logical_clock = 0
    batch[1].bid.ClearField("bidder_name")
    assert replication.entries_from(3, limit=1) == entries[2:]
    assert replication.entries_from(4, limit=2) == ()
    with pytest.raises(ValueError):
        replication.entries_from(1, limit=0)


def test_append_rejects_duplicate_and_skipped_index(replication: SQLiteReplication) -> None:
    first = noop(1)
    replication.append_local(first)
    for invalid_index in (1, 3):
        with pytest.raises(ValueError, match="sequential log index"):
            replication.append_local(noop(invalid_index))
    assert replication.entries_from(1, limit=3) == (first,)


def test_commit_is_monotonic_and_does_not_apply(
    replication: SQLiteReplication, storage: SQLiteStorage, path: Path
) -> None:
    for entry in (noop(1), noop(2, 2), noop(3, 2)):
        replication.append_local(entry)
    replication.advance_commit(1)
    assert storage.apply_next_committed(NoOpMachine()) == 1
    replication.advance_commit(2)
    for target in (2, 1, 0):
        replication.advance_commit(target)
        assert replication.progress() == LogProgress(3, 2, 2, 1)
    with pytest.raises(ValueError, match="stored log tail"):
        replication.advance_commit(4)
    assert SQLiteReplication(SQLiteStorage.open(path), NoOpMachine()).progress() == LogProgress(3, 2, 2, 1)


def test_prefix_propagates_persisted_term_error(replication: SQLiteReplication, path: Path) -> None:
    replication.append_local(noop(1))
    with closing(sqlite3.connect(path)) as connection, connection:
        connection.execute("PRAGMA ignore_check_constraints = ON")
        connection.execute("UPDATE raft_log SET term = 0 WHERE log_index = 1")
    with pytest.raises(StorageError, match="Invalid persisted term"):
        replication.matches_prefix(1, 1)


def test_prefix_does_not_treat_an_interior_gap_as_a_missing_suffix(
    replication: SQLiteReplication, path: Path
) -> None:
    replication.append_local(noop(1))
    replication.append_local(noop(2))
    with closing(sqlite3.connect(path)) as connection, connection:
        connection.execute("DELETE FROM raft_log WHERE log_index = 1")
    with pytest.raises(StorageError, match="Gap in persisted log at index 1"):
        replication.matches_prefix(1, 1)


def test_failed_append_commit_does_not_report_success(
    replication: SQLiteReplication, path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    connect = sqlite3.connect

    def authorize(action: int, argument: str | None, *_: object) -> int:
        if action == sqlite3.SQLITE_TRANSACTION and argument == "COMMIT":
            return sqlite3.SQLITE_DENY
        return sqlite3.SQLITE_OK

    def connect_with_failed_commit(*args, **kwargs) -> sqlite3.Connection:
        connection = connect(*args, **kwargs)
        connection.set_authorizer(authorize)
        return connection

    with monkeypatch.context() as patch:
        patch.setattr(sqlite3, "connect", connect_with_failed_commit)
        with pytest.raises(StorageError) as caught:
            replication.append_local(noop(1))
    assert isinstance(caught.value.__cause__, sqlite3.Error)
    reopened = SQLiteReplication(SQLiteStorage.open(path), NoOpMachine())
    assert reopened.progress() == LogProgress(0, 0, 0, 0)
    assert reopened.entries_from(1, limit=1) == ()
