"""File-backed contract tests for the local replication facade."""

from contextlib import closing, contextmanager
from pathlib import Path
import sqlite3

import pytest

from proto import auction_pb2 as auction
from proto import cluster_pb2 as cluster
from src.contracts import AuctionTransaction, LogProgress, MergeResult, StorageError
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


def test_merge_appends_only_missing_entries_and_survives_reopening(
    replication: SQLiteReplication, storage: SQLiteStorage, path: Path
) -> None:
    entries = tuple(noop(index, 1 if index < 3 else 2) for index in range(1, 6))
    assert replication.merge_entries(0, 0, entries[:2]) == MergeResult(True, 2)
    replication.advance_commit(1)
    assert storage.apply_next_committed(NoOpMachine()) == 1
    assert replication.merge_entries(1, 1, entries[1:4]) == MergeResult(True, 4)
    assert replication.merge_entries(4, 2, entries[4:]) == MergeResult(True, 5)
    reopened = SQLiteReplication(SQLiteStorage.open(path), NoOpMachine())
    assert reopened.entries_from(1, limit=10) == entries
    assert reopened.progress() == LogProgress(5, 2, 1, 1)


def test_duplicate_committed_entries_and_short_batches_do_not_rewrite_log(
    replication: SQLiteReplication, path: Path
) -> None:
    entries = (noop(1), noop(2), noop(3))
    replication.merge_entries(0, 0, entries)
    replication.advance_commit(2)
    with closing(sqlite3.connect(path)) as connection, connection:
        for operation in ("INSERT", "DELETE", "UPDATE"):
            connection.execute(f"""
                CREATE TRIGGER reject_{operation} BEFORE {operation} ON raft_log
                BEGIN SELECT RAISE(ABORT, 'duplicate batch must not rewrite the log'); END
            """)
    for batch in (entries, entries, entries[:2]):
        assert replication.merge_entries(0, 0, batch) == MergeResult(True, len(batch))
    assert replication.entries_from(1, limit=4) == entries
    assert replication.progress() == LogProgress(3, 1, 2, 0)


def test_heartbeats_and_prefix_mismatches_leave_log_unchanged(replication: SQLiteReplication) -> None:
    assert replication.merge_entries(0, 0, ()) == MergeResult(True, 0)
    entries = (noop(1), noop(2, 2))
    replication.merge_entries(0, 0, entries)

    assert replication.merge_entries(1, 1, ()) == MergeResult(True, 1)
    assert replication.merge_entries(1, 2, ()) == MergeResult(False, None)
    assert replication.merge_entries(3, 2, (noop(4, 2),)) == MergeResult(False, None)
    assert replication.merge_entries(1, 2, (noop(2, 2),)) == MergeResult(False, None)
    assert replication.merge_entries(_MAX_COUNTER, _MAX_COUNTER, ()) == MergeResult(False, None)
    assert replication.entries_from(1, limit=3) == entries
    assert replication.progress() == LogProgress(2, 2, 0, 0)


@pytest.mark.parametrize("counter", [-1, True, False, _MAX_COUNTER + 1, 1.5])
def test_merge_validates_predecessor_counters(replication: SQLiteReplication, counter: object) -> None:
    for index, term in ((counter, 1), (1, counter)):
        with pytest.raises(ValueError, match="Prefix"):
            replication.merge_entries(index, term, ())


@pytest.mark.parametrize(("index", "term"), [(0, 1), (1, 0)])
def test_merge_rejects_mixed_zero_predecessor(replication: SQLiteReplication, index: int, term: int) -> None:
    with pytest.raises(ValueError, match="sentinel"):
        replication.merge_entries(index, term, ())


def test_merge_rejects_match_index_overflow(replication: SQLiteReplication) -> None:
    with pytest.raises(ValueError, match="SQLite integer range"):
        replication.merge_entries(_MAX_COUNTER, 1, (noop(1),))


@pytest.mark.parametrize(("entries", "message"), [
    ((noop(3, 2),), "sequential log index"),
    ((noop(2, 2), noop(2, 2)), "sequential log index"),
    ((noop(2, 2), noop(4, 2)), "sequential log index"),
    ((noop(2),), "term cannot decrease"),
    ((noop(2, 3), noop(3, 2)), "term cannot decrease"),
    ((noop(2, 2), cluster.LogEntry(log_index=3, term=2)), "supported command"),
    ((cluster.LogEntry(log_index=2, term=2, bid=auction.BidRequest()),), "known command field"),
    ((cluster.LogEntry(log_index=2, term=2, logical_clock=_MAX_COUNTER + 1, no_op=cluster.NoOp()),),
     "logical clock"),
    ((noop(2, _MAX_COUNTER + 1),), "term must be an integer"),
])
def test_malformed_batches_fail_before_mismatch_or_mutation(
    replication: SQLiteReplication, entries: tuple[cluster.LogEntry, ...], message: str
) -> None:
    original = (noop(1), noop(2), noop(3))
    replication.merge_entries(0, 0, original)
    with pytest.raises(ValueError, match=message):
        replication.merge_entries(1, 2, entries)  # Local predecessor has term 1.
    assert replication.entries_from(1, limit=4) == original
    assert replication.progress() == LogProgress(3, 1, 0, 0)


def test_invalid_entry_after_duplicate_and_conflict_preserves_original_suffix(
    replication: SQLiteReplication,
) -> None:
    original = (noop(1), noop(2), noop(3))
    replication.merge_entries(0, 0, original)
    with pytest.raises(ValueError, match="supported command"):
        replication.merge_entries(0, 0, (original[0], noop(2, 2), cluster.LogEntry(log_index=3, term=2)))
    assert replication.entries_from(1, limit=4) == original


@pytest.mark.parametrize(("conflict_at", "new_tail"), [(2, 2), (4, 7)])
def test_uncommitted_conflict_replaces_suffix_from_first_difference(
    replication: SQLiteReplication, conflict_at: int, new_tail: int
) -> None:
    original = tuple(noop(index) for index in range(1, 6))
    replication.merge_entries(0, 0, original)
    replication.advance_commit(conflict_at - 1)
    replacement = tuple(noop(index, 2) for index in range(conflict_at, new_tail + 1))
    batch = original[1:conflict_at - 1] + replacement
    assert replication.merge_entries(1, 1, batch) == MergeResult(True, new_tail)
    assert replication.entries_from(1, limit=10) == original[:conflict_at - 1] + replacement
    assert replication.progress() == LogProgress(new_tail, 2, conflict_at - 1, 0)


@pytest.mark.parametrize("conflict_at", [1, 2])
def test_committed_conflicts_raise_storage_error_without_changes(
    replication: SQLiteReplication, storage: SQLiteStorage, conflict_at: int
) -> None:
    original = (noop(1), noop(2), noop(3))
    replication.merge_entries(0, 0, original)
    replication.advance_commit(2)
    assert storage.apply_next_committed(NoOpMachine()) == 1
    with pytest.raises(StorageError, match=f"committed log index {conflict_at}"):
        replication.merge_entries(conflict_at - 1, int(conflict_at > 1), (noop(conflict_at, 2),))
    assert replication.entries_from(1, limit=4) == original
    assert replication.progress() == LogProgress(3, 1, 2, 1)


def _bid_entry() -> cluster.LogEntry:
    return cluster.LogEntry(
        log_index=1, term=1, logical_clock=21,
        bid=auction.BidRequest(request_id="r1", auction_id="A1", amount_lkr=60_000),
    )


def test_retransmission_ignores_unknown_outer_fields_without_mutating_input(
    replication: SQLiteReplication, path: Path
) -> None:
    entry = _bid_entry()
    entry.MergeFromString(b"\xa0\x06\x01")  # Unknown field 100, varint 1.
    entry.bid.MergeFromString(b"\xa0\x06\x02")
    original_wire = entry.SerializeToString()
    assert replication.merge_entries(0, 0, (entry,)) == MergeResult(True, 1)

    reopened = SQLiteReplication(SQLiteStorage.open(path), NoOpMachine())
    stored, = reopened.entries_from(1, limit=1)
    assert stored != entry
    assert stored.bid == entry.bid
    assert not stored.bid.HasField("bidder_name")
    assert stored.logical_clock == 21
    assert reopened.merge_entries(0, 0, (entry,)) == MergeResult(True, 1)
    assert entry.SerializeToString() == original_wire
    assert reopened.entries_from(1, limit=1) == (stored,)


@pytest.mark.parametrize("difference", ["payload", "clock", "command", "presence", "unknown inner field"])
def test_same_index_and_term_with_different_persisted_content_is_an_error(
    replication: SQLiteReplication, difference: str
) -> None:
    original = _bid_entry()
    original.bid.MergeFromString(b"\xa0\x06\x01")
    replication.merge_entries(0, 0, (original,))
    incoming = cluster.LogEntry()
    incoming.CopyFrom(original)
    if difference == "payload":
        incoming.bid.amount_lkr += 1
    elif difference == "clock":
        incoming.logical_clock += 1
    elif difference == "command":
        incoming.no_op.SetInParent()
    elif difference == "presence":
        incoming.bid.bidder_name = ""
    else:
        incoming.bid.DiscardUnknownFields()

    with pytest.raises(StorageError, match="Different content at log index 1 in the same term"):
        replication.merge_entries(0, 0, (incoming,))
    assert replication.entries_from(1, limit=1) == (original,)


@pytest.mark.parametrize(("predecessor", "batch"), [(2, ()), (1, (noop(2), noop(3)))])
def test_merge_propagates_persisted_gap(
    replication: SQLiteReplication, path: Path, predecessor: int, batch: tuple[cluster.LogEntry, ...]
) -> None:
    replication.merge_entries(0, 0, (noop(1), noop(2), noop(3)))
    with closing(sqlite3.connect(path)) as connection, connection:
        connection.execute("DELETE FROM raft_log WHERE log_index = 2")
    with pytest.raises(StorageError, match="Gap in persisted log"):
        replication.merge_entries(predecessor, 1, batch)


def test_failed_merge_commit_preserves_original_suffix(
    replication: SQLiteReplication, path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    original = (noop(1), noop(2), noop(3))
    replication.merge_entries(0, 0, original)
    replication.advance_commit(1)
    connect = sqlite3.connect

    def deny_commit(action: int, argument: str | None, *_: object) -> int:
        if action == sqlite3.SQLITE_TRANSACTION and argument == "COMMIT":
            return sqlite3.SQLITE_DENY
        return sqlite3.SQLITE_OK

    def connect_with_failed_commit(*args, **kwargs) -> sqlite3.Connection:
        connection = connect(*args, **kwargs)
        connection.set_authorizer(deny_commit)
        return connection

    with monkeypatch.context() as patch:
        patch.setattr(sqlite3, "connect", connect_with_failed_commit)
        with pytest.raises(StorageError) as caught:
            replication.merge_entries(1, 1, (noop(2, 2),))
    assert isinstance(caught.value.__cause__, sqlite3.Error)
    reopened = SQLiteReplication(SQLiteStorage.open(path), NoOpMachine())
    assert reopened.entries_from(1, limit=4) == original
    assert reopened.progress() == LogProgress(3, 1, 1, 0)


def test_merge_rechecks_predecessor_using_writer_view(
    replication: SQLiteReplication, storage: SQLiteStorage, monkeypatch: pytest.MonkeyPatch
) -> None:
    replication.append_local(noop(1))
    assert replication.matches_prefix(1, 1)
    write_transaction = storage.log_write_transaction

    @contextmanager
    def transaction_with_changed_predecessor():
        with write_transaction() as log:
            log.replace_suffix(1, (noop(1, 2),))
            # Only the writer connection can see this replacement before commit.
            yield log

    monkeypatch.setattr(storage, "log_write_transaction", transaction_with_changed_predecessor)
    assert replication.merge_entries(1, 1, (noop(2, 2),)) == MergeResult(False, None)
    assert replication.entries_from(1, limit=3) == (noop(1, 2),)
