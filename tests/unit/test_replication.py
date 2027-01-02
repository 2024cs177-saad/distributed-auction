"""File-backed contract tests for the local replication facade."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from pathlib import Path
import sqlite3
from threading import Event, get_ident, local

import pytest

from proto import auction_pb2 as auction
from proto import cluster_pb2 as cluster
from src.contracts import (
    AuctionSnapshot, AuctionTransaction, LogProgress, MergeResult, RecordedRequest, StateMachine, StorageError,
)
from src.replication import SQLiteReplication
from src.storage import SQLiteStorage, _RaftLog
from tests.integration.storage_scenarios import AUCTION_ID, ScriptedMachine, accept_bid, accepted, bid, outcome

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
    assert replication.validated_progress() == LogProgress(0, 0, 0, 0)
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
    assert reopened.validated_progress() == LogProgress(2, 3, 1, 0)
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


@pytest.mark.parametrize(("tail", "gap", "predecessor", "batch", "committed"), [
    (3, 2, 3, (), 0),                       # First heartbeat sees an existing predecessor.
    (10, 3, 8, (), 8),                      # Missing row inside the committed prefix.
    (4, 1, 3, (), 0),                       # Prefix must start at index 1.
    (3, 2, 3, (noop(4),), 0),               # Would append.
    (4, 2, 3, (noop(4, 2), noop(5, 2)), 0), # Would replace and extend.
])
def test_merge_rejects_gap_beneath_matching_predecessor(
    replication: SQLiteReplication, path: Path, tail: int, gap: int, predecessor: int,
    batch: tuple[cluster.LogEntry, ...], committed: int,
) -> None:
    replication.merge_entries(0, 0, tuple(noop(index) for index in range(1, tail + 1)))
    replication.advance_commit(committed)
    replication.apply_committed(committed)
    query = "SELECT * FROM raft_log ORDER BY log_index"
    with closing(sqlite3.connect(path)) as connection, connection:
        connection.execute("DELETE FROM raft_log WHERE log_index = ?", (gap,))
        before = connection.execute(query).fetchall()

    with pytest.raises(StorageError, match="Gap in persisted log"):
        replication.merge_entries(predecessor, 1, batch)

    with closing(sqlite3.connect(path)) as connection:
        assert connection.execute(query).fetchall() == before
    assert replication.progress() == LogProgress(tail, 1, committed, committed)
    with pytest.raises(StorageError, match="Raft log.*contiguous"):
        SQLiteStorage.open(path)


def test_prefix_checks_only_requested_indexes_without_decoding_history(
    replication: SQLiteReplication, path: Path,
) -> None:
    entries = tuple(noop(index) for index in range(1, 6))
    replication.merge_entries(0, 0, entries)
    with closing(sqlite3.connect(path)) as connection, connection:
        connection.execute("UPDATE raft_log SET command_payload = X'FF' WHERE log_index = 1")
        connection.execute("DELETE FROM raft_log WHERE log_index = 4")

    with pytest.raises(StorageError):
        replication.entries_from(1, limit=1)
    assert replication.matches_prefix(0, 0)
    assert replication.matches_prefix(2, 1)
    assert replication.merge_entries(0, 0, ()) == MergeResult(True, 0)
    assert replication.merge_entries(2, 1, (entries[2],)) == MergeResult(True, 3)
    assert not replication.matches_prefix(6, 1)
    assert replication.merge_entries(6, 1, ()) == MergeResult(False, None)
    with pytest.raises(StorageError, match="Gap in persisted log at index 4"):
        replication.merge_entries(2, 1, entries[2:])
    with pytest.raises(StorageError, match="Gap in persisted log"):
        replication.matches_prefix(5, 1)
    assert replication.progress() == LogProgress(5, 1, 0, 0)
    with pytest.raises(StorageError, match="Gap in persisted log through index 5"):
        replication.validated_progress()


def test_standalone_prefix_check_uses_one_read_snapshot(
    replication: SQLiteReplication, path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    replication.merge_entries(0, 0, (noop(1), noop(2), noop(3)))
    term_at = _RaftLog.term_at

    def read_then_remove_earlier_index(log: _RaftLog, index: int) -> int | None:
        term = term_at(log, index)
        # WAL lets this writer commit while the reader holds its original snapshot.
        with closing(sqlite3.connect(path, timeout=0)) as writer, writer:
            assert writer.execute("DELETE FROM raft_log WHERE log_index = 2").rowcount == 1
        return term

    with monkeypatch.context() as patch:
        patch.setattr(_RaftLog, "term_at", read_then_remove_earlier_index)
        assert replication.matches_prefix(3, 1)

    with pytest.raises(StorageError, match="Gap in persisted log"):
        replication.matches_prefix(3, 1)
    with pytest.raises(StorageError, match="Gap in persisted log"):
        replication.merge_entries(3, 1, ())


def test_merge_checks_continuity_in_writer_view_and_rolls_back_on_failure(
    replication: SQLiteReplication, storage: SQLiteStorage, monkeypatch: pytest.MonkeyPatch,
) -> None:
    original = (noop(1), noop(2), noop(3))
    replication.merge_entries(0, 0, original)
    assert replication.matches_prefix(3, 1)
    write_transaction = storage.log_write_transaction

    @contextmanager
    def transaction_with_gap():
        with write_transaction() as log:
            # The uncommitted gap is visible only on the scoped writer connection.
            log._connection.execute("DELETE FROM raft_log WHERE log_index = 2")
            yield log

    with monkeypatch.context() as patch:
        patch.setattr(storage, "log_write_transaction", transaction_with_gap)
        with pytest.raises(StorageError, match="Gap in persisted log"):
            replication.merge_entries(3, 1, (noop(4),))

    assert replication.entries_from(1, limit=4) == original
    assert replication.progress() == LogProgress(3, 1, 0, 0)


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


def test_reconcile_follower_bounds_commitment_and_leaves_application_separate(
    replication: SQLiteReplication,
) -> None:
    entries = tuple(noop(index) for index in range(1, 6))
    assert replication.reconcile_follower(0, 0, (), 9) == MergeResult(True, 0)
    assert replication.progress() == LogProgress(0, 0, 0, 0)
    assert replication.reconcile_follower(0, 0, entries[:2], 1) == MergeResult(True, 2)
    assert replication.progress() == LogProgress(2, 1, 1, 0)
    assert replication.reconcile_follower(1, 1, entries[1:], 3) == MergeResult(True, 5)
    assert replication.progress() == LogProgress(5, 1, 3, 0)

    # A short duplicate confirms only its own range and cannot regress commitment.
    assert replication.reconcile_follower(0, 0, entries[:2], 9) == MergeResult(True, 2)
    assert replication.reconcile_follower(5, 1, (), 1) == MergeResult(True, 5)
    assert replication.progress() == LogProgress(5, 1, 3, 0)
    assert replication.reconcile_follower(2, 1, entries[2:4], 9) == MergeResult(True, 4)
    assert replication.progress() == LogProgress(5, 1, 4, 0)
    assert replication.reconcile_follower(5, 1, (), 9) == MergeResult(True, 5)
    assert replication.progress() == LogProgress(5, 1, 5, 0)
    assert replication.entries_from(1, limit=6) == entries


@pytest.mark.parametrize(("prev_index", "prev_term"), [(3, 2), (4, 1)], ids=["wrong-term", "missing"])
@pytest.mark.parametrize("batch", [False, True], ids=["heartbeat", "batch"])
def test_reconcile_follower_mismatch_does_not_write(
    replication: SQLiteReplication, prev_index: int, prev_term: int, batch: bool,
) -> None:
    original = (noop(1), noop(2), noop(3))
    replication.merge_entries(0, 0, original)
    entries = (noop(prev_index + 1, 2),) if batch else ()
    assert replication.reconcile_follower(prev_index, prev_term, entries, 9) == MergeResult(False, None)
    assert replication.entries_from(1, limit=4) == original
    assert replication.progress() == LogProgress(3, 1, 0, 0)


@pytest.mark.parametrize("entries", [(), (noop(4),)], ids=["heartbeat", "batch"])
def test_reconcile_follower_rejects_a_gap_before_the_predecessor(
    replication: SQLiteReplication, path: Path, entries: tuple[cluster.LogEntry, ...],
) -> None:
    replication.merge_entries(0, 0, (noop(1), noop(2), noop(3)))
    with closing(sqlite3.connect(path)) as connection, connection:
        connection.execute("DELETE FROM raft_log WHERE log_index = 2")
    with pytest.raises(StorageError, match="Gap in persisted log"):
        replication.reconcile_follower(3, 1, entries, 9)
    assert replication.progress() == LogProgress(3, 1, 0, 0)


def test_reconcile_follower_replaces_only_uncommitted_conflicts(replication: SQLiteReplication) -> None:
    original = (noop(1), noop(2), noop(3))
    replication.merge_entries(0, 0, original)
    replica_entry = noop(2, 2)
    replication.advance_commit(1)
    assert replication.reconcile_follower(1, 1, (replica_entry,), 9) == MergeResult(True, 2)
    changed = noop(2, 2)
    changed.logical_clock += 1
    with pytest.raises(StorageError, match="Different content"):
        replication.reconcile_follower(1, 1, (changed,), 9)
    with pytest.raises(StorageError, match="committed log index 2"):
        replication.reconcile_follower(1, 1, (noop(2, 3),), 9)
    assert replication.entries_from(1, limit=4) == (original[0], replica_entry)
    assert replication.progress() == LogProgress(2, 2, 2, 0)


@pytest.mark.parametrize("leader_commit", [-1, True, 1.5, "1", _MAX_COUNTER + 1])
def test_reconcile_follower_rejects_invalid_leader_commit(
    replication: SQLiteReplication, leader_commit: object,
) -> None:
    with pytest.raises(ValueError, match="Leader commit"):
        replication.reconcile_follower(0, 0, (noop(1),), leader_commit)
    assert replication.progress() == LogProgress(0, 0, 0, 0)


def test_reconcile_follower_validates_batch_before_matching(replication: SQLiteReplication) -> None:
    with pytest.raises(ValueError, match="Expected sequential log index"):
        replication.reconcile_follower(2, 1, (noop(4),), 4)
    assert replication.progress() == LogProgress(0, 0, 0, 0)


def test_advancing_heartbeat_rechecks_predecessor_under_writer_lock(
    replication: SQLiteReplication, storage: SQLiteStorage, path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    replication.merge_entries(0, 0, (noop(1), noop(2)))
    original_writer = storage.log_write_transaction
    other = SQLiteStorage.open(path, timeout_seconds=0)

    def writer_after_replacement():
        other.replace_suffix(2, (noop(2, 2),))
        return original_writer()

    monkeypatch.setattr(storage, "log_write_transaction", writer_after_replacement)
    assert replication.reconcile_follower(2, 1, (), 2) == MergeResult(False, None)
    assert replication.entries_from(1, limit=3) == (noop(1), noop(2, 2))
    assert replication.progress() == LogProgress(2, 2, 0, 0)


def test_satisfied_heartbeat_matches_in_the_progress_snapshot(
    replication: SQLiteReplication, path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    replication.merge_entries(0, 0, (noop(1), noop(2)))
    replication.advance_commit(1)
    other = SQLiteStorage.open(path, timeout_seconds=0)
    matches_prefix = _RaftLog.matches_prefix

    def match_after_replacement(log: _RaftLog, index: int, term: int) -> bool:
        other.replace_suffix(2, (noop(2, 2),))
        return matches_prefix(log, index, term)

    with monkeypatch.context() as patch:
        patch.setattr(_RaftLog, "matches_prefix", match_after_replacement)
        assert replication.reconcile_follower(2, 1, (), 1) == MergeResult(True, 2)

    assert replication.reconcile_follower(2, 1, (), 1) == MergeResult(False, None)
    assert replication.progress() == LogProgress(2, 2, 1, 0)


def _seed_application_log(replication: SQLiteReplication, *, committed: int, tail: int) -> None:
    replication.merge_entries(0, 0, tuple(noop(index, 2) for index in range(1, tail + 1)))
    replication.advance_commit(committed)


def test_apply_committed_respects_target_and_is_idempotent(storage: SQLiteStorage) -> None:
    seen: list[cluster.LogEntry] = []

    def record(entry: cluster.LogEntry, _: AuctionTransaction) -> None:
        seen.append(entry)

    replication = SQLiteReplication(storage, ScriptedMachine(record))
    assert replication.apply_committed(0) is None
    _seed_application_log(replication, committed=5, tail=6)
    for target, applied in ((0, 0), (1, 1), (3, 3), (3, 3), (2, 3), (0, 3), (5, 5)):
        assert replication.apply_committed(target) is None
        assert replication.progress() == LogProgress(6, 2, 5, applied)
        assert seen == [noop(index, 2) for index in range(1, applied + 1)]
    assert storage.result_at(1) is None  # NoOp advances progress without an outcome.


@pytest.mark.parametrize("target", [-1, True, False, 1.0, "1", None, _MAX_COUNTER + 1])
def test_apply_committed_rejects_malformed_target(replication: SQLiteReplication, target: object) -> None:
    _seed_application_log(replication, committed=2, tail=3)
    with pytest.raises(ValueError, match="Application target must be an integer"):
        replication.apply_committed(target)
    assert replication.progress() == LogProgress(3, 2, 2, 0)


@pytest.mark.parametrize("target", [4, 5, _MAX_COUNTER])
def test_excessive_application_target_cannot_partially_apply(
    replication: SQLiteReplication, target: int
) -> None:
    _seed_application_log(replication, committed=3, tail=4)
    replication.apply_committed(1)
    with pytest.raises(ValueError, match="cannot exceed the commit index"):
        replication.apply_committed(target)
    assert replication.progress() == LogProgress(4, 2, 3, 1)


@pytest.mark.parametrize("failure_index", [1, 2])
def test_application_failure_preserves_durable_prefix_and_retry_resumes(
    storage: SQLiteStorage, path: Path, failure_index: int
) -> None:
    commands = (bid(1, "first", 60_000), bid(2, "second", 65_000), bid(3, "low", 55_000))
    seen = []

    def script(entry: cluster.LogEntry, tx: AuctionTransaction) -> auction.ClientResult:
        seen.append(entry)
        if entry.bid.request_id == "low":
            rejected = outcome(entry, auction.RESULT_CODE_BID_TOO_LOW)
            tx.put_request("low", RecordedRequest(entry.bid, rejected))
            return rejected
        return accept_bid(entry, tx)

    def fail_after_staging(entry: cluster.LogEntry, tx: AuctionTransaction) -> auction.ClientResult:
        result = script(entry, tx)
        if entry.log_index == failure_index:
            raise RuntimeError("application failed after staging")
        return result

    replication = SQLiteReplication(storage, ScriptedMachine(fail_after_staging))
    replication.merge_entries(0, 0, commands)
    replication.advance_commit(3)
    with pytest.raises(RuntimeError, match="failed after staging"):
        replication.apply_committed(3)
    assert seen == list(commands[:failure_index])

    # A no-op on the original facade proves the failed call released its lock.
    assert not replication._application_lock.locked()
    replication.apply_committed(0)
    reopened = SQLiteStorage.open(path)
    resumed = SQLiteReplication(reopened, ScriptedMachine(script))
    assert resumed.progress() == LogProgress(3, 2, 3, failure_index - 1)
    snapshot = reopened.auction_snapshot(AUCTION_ID)
    assert snapshot.applied_index == failure_index - 1
    if failure_index == 1:
        assert snapshot.auction is None
    else:
        assert snapshot.auction.highest_bid_lkr == 60_000
        assert reopened.recorded_request("first").result == reopened.result_at(1)
    failed = commands[failure_index - 1]
    assert reopened.recorded_request(failed.bid.request_id) is None
    assert reopened.result_at(failure_index) is None
    assert reopened.recorded_request("low") is None
    assert seen == list(commands[:failure_index])  # Construction does not replay.

    resumed.apply_committed(3)
    assert seen == [*commands[:failure_index], *commands[failure_index - 1:]]
    assert resumed.progress() == LogProgress(3, 2, 3, 3)
    assert reopened.auction_snapshot(AUCTION_ID).auction.highest_bid_lkr == 65_000
    assert reopened.recorded_request("second").result == reopened.result_at(2)
    assert reopened.recorded_request("low").result == reopened.result_at(3)
    assert reopened.result_at(3).code == auction.RESULT_CODE_BID_TOO_LOW


def test_application_commit_failure_is_propagated_and_can_be_retried(
    replication: SQLiteReplication, path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _seed_application_log(replication, committed=2, tail=3)
    connect = sqlite3.connect
    denied_commits = []

    def connect_with_failed_commit(*args, **kwargs) -> sqlite3.Connection:
        connection = connect(*args, **kwargs)
        applying = False

        def authorize(action: int, argument: str | None, column: str | None, *_: object) -> int:
            nonlocal applying
            if action == sqlite3.SQLITE_UPDATE and argument == "replication_progress" and column == "last_applied":
                applying = True
            if applying and action == sqlite3.SQLITE_TRANSACTION and argument == "COMMIT":
                denied_commits.append(argument)
                return sqlite3.SQLITE_DENY
            return sqlite3.SQLITE_OK

        connection.set_authorizer(authorize)
        return connection

    with monkeypatch.context() as patch:
        patch.setattr(sqlite3, "connect", connect_with_failed_commit)
        with pytest.raises(StorageError, match="not authorized") as caught:
            replication.apply_committed(2)
    assert isinstance(caught.value.__cause__, sqlite3.Error)
    assert denied_commits == ["COMMIT"]
    assert SQLiteStorage.open(path).progress() == LogProgress(3, 2, 2, 0)
    replication.apply_committed(2)
    assert replication.progress() == LogProgress(3, 2, 2, 2)


def test_application_missing_committed_entry_propagates_storage_error(
    replication: SQLiteReplication, path: Path
) -> None:
    _seed_application_log(replication, committed=2, tail=3)
    with closing(sqlite3.connect(path)) as connection, connection:
        connection.execute("DELETE FROM raft_log WHERE log_index = 1")
    with pytest.raises(StorageError, match="Missing next committed log entry at index 1"):
        replication.apply_committed(2)
    assert replication.progress() == LogProgress(3, 2, 2, 0)


def test_later_mutation_commit_failure_preserves_first_outcome(
    storage: SQLiteStorage, path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    first, second = bid(1, "first", 60_000), bid(2, "second", 65_000)
    attempted = []

    def script(entry: cluster.LogEntry, tx: AuctionTransaction) -> auction.ClientResult:
        result = accept_bid(entry, tx)
        attempted.append(entry.log_index)
        return result

    machine = ScriptedMachine(script)
    replication = SQLiteReplication(storage, machine)
    replication.merge_entries(0, 0, (first, second))
    replication.advance_commit(2)
    connect = sqlite3.connect
    denied = []

    def connect_with_denied_commit(*args, **kwargs) -> sqlite3.Connection:
        connection = connect(*args, **kwargs)
        applying = False

        def authorize(action, table, column, *_):
            nonlocal applying
            if action == sqlite3.SQLITE_UPDATE and (table, column) == ("replication_progress", "last_applied"):
                applying = True
            if applying and action == sqlite3.SQLITE_TRANSACTION and table == "COMMIT" and attempted == [1, 2]:
                denied.append(attempted[-1])
                return sqlite3.SQLITE_DENY
            return sqlite3.SQLITE_OK

        connection.set_authorizer(authorize)
        return connection

    with monkeypatch.context() as patch:
        patch.setattr(sqlite3, "connect", connect_with_denied_commit)
        with pytest.raises(StorageError) as caught:
            replication.apply_committed(2)
    assert isinstance(caught.value.__cause__, sqlite3.Error)
    assert denied == [2]

    resumed = SQLiteReplication(SQLiteStorage.open(path), machine)
    assert resumed.progress() == LogProgress(2, 2, 2, 1)
    assert resumed.auction_snapshot(AUCTION_ID) == AuctionSnapshot(accepted(first).auction, 1)
    assert resumed.recorded_request("first") == RecordedRequest(first.bid, accepted(first))
    assert resumed.result_at(1) == accepted(first)
    assert resumed.recorded_request("second") is None
    assert resumed.result_at(2) is None
    resumed.apply_committed(2)
    assert attempted == [1, 2, 2]
    assert resumed.auction_snapshot(AUCTION_ID) == AuctionSnapshot(accepted(second).auction, 2)
    assert resumed.recorded_request("second") == RecordedRequest(second.bid, accepted(second))
    assert resumed.result_at(2) == accepted(second)


@pytest.mark.parametrize("advance", [False, True])
def test_application_uses_durable_progress_if_storage_returns_none(
    replication: SQLiteReplication, storage: SQLiteStorage, monkeypatch: pytest.MonkeyPatch, advance: bool
) -> None:
    _seed_application_log(replication, committed=2, tail=3)
    apply_next = storage.apply_next_committed
    calls = []

    def report_no_work(state_machine: StateMachine) -> None:
        calls.append(state_machine)
        assert len(calls) == 1, "application retried without progress"
        if advance:
            assert apply_next(state_machine) == 1
        return None

    monkeypatch.setattr(storage, "apply_next_committed", report_no_work)
    if advance:
        assert replication.apply_committed(1) is None
    else:
        with pytest.raises(StorageError, match="did not advance"):
            replication.apply_committed(1)
    assert len(calls) == 1
    assert replication.progress() == LogProgress(3, 2, 2, int(advance))


@pytest.mark.parametrize(("first_target", "second_target"), [(2, 2), (2, 4), (4, 2)])
def test_concurrent_application_calls_stay_within_their_targets(
    storage: SQLiteStorage, monkeypatch: pytest.MonkeyPatch, first_target: int, second_target: int
) -> None:
    started_application = Event()
    second_attempted_lock = Event()
    release_first_entry = Event()
    seen = []

    def record(entry: cluster.LogEntry, _: AuctionTransaction) -> None:
        seen.append(entry.log_index)
        if entry.log_index == 1:
            started_application.set()
            assert release_first_entry.wait(timeout=10)

    replication = SQLiteReplication(storage, ScriptedMachine(record))
    _seed_application_log(replication, committed=6, tail=7)
    real_lock = replication._application_lock
    read_progress = storage.progress
    worker = local()

    # Observe the second attempt without changing what the real lock protects.
    class TracedLock:
        owner: int | None = None

        def __enter__(self):
            if real_lock.locked():
                second_attempted_lock.set()
            assert real_lock.acquire(timeout=10)
            self.owner = get_ident()

        def __exit__(self, *exc):
            self.owner = None
            real_lock.release()

    lock = TracedLock()

    def check_progress() -> LogProgress:
        if getattr(worker, "applying", False):
            assert lock.owner == get_ident(), "application progress must be checked under its own lock"
        return read_progress()

    def apply(target: int) -> None:
        worker.applying = True
        replication.apply_committed(target)

    monkeypatch.setattr(replication, "_application_lock", lock)
    monkeypatch.setattr(storage, "progress", check_progress)
    with ThreadPoolExecutor(max_workers=2) as executor:
        first = executor.submit(apply, first_target)
        try:
            assert started_application.wait(timeout=10)
            second = executor.submit(apply, second_target)
            assert second_attempted_lock.wait(timeout=10)
            assert replication.progress() == LogProgress(7, 2, 6, 0)
        finally:
            release_first_entry.set()
        assert first.result(timeout=10) is None
        assert second.result(timeout=10) is None

    target = max(first_target, second_target)
    assert seen == list(range(1, target + 1))
    assert replication.progress() == LogProgress(7, 2, 6, target)


def test_commitment_can_advance_between_entries_without_extending_application_target(
    replication: SQLiteReplication, storage: SQLiteStorage, monkeypatch: pytest.MonkeyPatch
) -> None:
    _seed_application_log(replication, committed=2, tail=5)
    first_durable = Event()
    resume = Event()
    apply_next = storage.apply_next_committed

    def pause_after_first_commit(state_machine: StateMachine) -> int | None:
        index = apply_next(state_machine)
        if index == 1:
            first_durable.set()
            assert resume.wait(timeout=10)
        return index

    monkeypatch.setattr(storage, "apply_next_committed", pause_after_first_commit)
    with ThreadPoolExecutor(max_workers=1) as executor:
        worker = executor.submit(replication.apply_committed, 2)
        try:
            assert first_durable.wait(timeout=10)
            replication.advance_commit(4)
            assert replication.progress() == LogProgress(5, 2, 4, 1)
        finally:
            resume.set()
        assert worker.result(timeout=10) is None
    assert replication.progress() == LogProgress(5, 2, 4, 2)


def test_local_reads_on_empty_log(replication: SQLiteReplication) -> None:
    assert replication.result_at(1) is None
    assert replication.result_at(_MAX_COUNTER) is None
    assert replication.auction_snapshot(AUCTION_ID) == AuctionSnapshot(None, 0)
    assert replication.recorded_request("unknown") is None
    assert replication.progress() == LogProgress(0, 0, 0, 0)


def test_result_lookup_propagates_missing_applied_entry(
    replication: SQLiteReplication, path: Path
) -> None:
    _seed_application_log(replication, committed=3, tail=3)
    replication.apply_committed(3)
    assert replication.result_at(2) is None
    before = replication.progress()
    with closing(sqlite3.connect(path)) as connection, connection:
        connection.execute("DELETE FROM raft_log WHERE log_index = 2")
    with pytest.raises(StorageError, match="Missing applied log entry at index 2"):
        replication.result_at(2)
    assert replication.result_at(1) is None
    assert replication.progress() == before


@pytest.mark.parametrize("index", [0, -1, True, False, 1.0, "1", _MAX_COUNTER + 1])
def test_result_read_rejects_invalid_index(replication: SQLiteReplication, index: object) -> None:
    with pytest.raises(ValueError, match="result index"):
        replication.result_at(index)


@pytest.mark.parametrize(("value", "error"), [("", ValueError), (" \t", ValueError), (42, TypeError)])
def test_local_reads_preserve_id_validation(
    replication: SQLiteReplication, value: object, error: type[Exception]
) -> None:
    with pytest.raises(error, match="auction ID"):
        replication.auction_snapshot(value)
    with pytest.raises(error, match="request ID"):
        replication.recorded_request(value)


def test_applied_reads_preserve_outcomes_and_detach_messages(storage: SQLiteStorage, path: Path) -> None:
    created = auction.Auction(
        auction_id=AUCTION_ID, item_name="Laptop", starting_price_lkr=50_000, status=auction.AUCTION_STATUS_OPEN,
    )
    create = cluster.LogEntry(log_index=1, term=2, create=auction.CreateRequest(
        request_id="create", auction_id=AUCTION_ID, item_name="Laptop", starting_price_lkr=50_000,
    ))
    original, retry, conflict, low = (
        bid(2, "bid", 60_000), bid(3, "bid", 60_000), bid(4, "bid", 65_000), bid(5, "low", 55_000),
    )
    create_result = auction.ClientResult(
        request_id="create", committed_log_index=1, code=auction.RESULT_CODE_OK, auction=created,
    )
    original_result = accepted(original)
    conflict_result = outcome(conflict, auction.RESULT_CODE_ID_CONFLICT)
    low_result = outcome(low, auction.RESULT_CODE_BID_TOO_LOW)
    seen: list[int] = []

    def script(entry: cluster.LogEntry, tx: AuctionTransaction) -> auction.ClientResult | None:
        seen.append(entry.log_index)
        match entry.log_index:
            case 1:
                tx.put_auction(created)
                tx.put_request("create", RecordedRequest(entry.create, create_result))
                return create_result
            case 2:
                return accept_bid(entry, tx)
            case 3:
                return tx.get_request("bid").result
            case 4:
                return conflict_result
            case 5:
                tx.put_request("low", RecordedRequest(entry.bid, low_result))
                return low_result
            case 6:
                return None
        pytest.fail(f"Unexpected application of index {entry.log_index}")

    machine = ScriptedMachine(script)
    replication = SQLiteReplication(storage, machine)
    entries = (create, original, retry, conflict, low, noop(6, 2), bid(7, "pending", 70_000), bid(8, "tail", 80_000))
    replication.merge_entries(0, 0, entries)
    replication.advance_commit(7)
    replication.apply_committed(1)
    snapshot = replication.auction_snapshot(AUCTION_ID)
    assert snapshot == AuctionSnapshot(created, 1)
    assert not snapshot.auction.HasField("highest_bid_lkr")
    assert not snapshot.auction.HasField("highest_bidder_id")
    assert not snapshot.auction.HasField("highest_bidder_name")

    replication.apply_committed(4)
    assert replication.auction_snapshot(AUCTION_ID) == AuctionSnapshot(original_result.auction, 4)
    replication.apply_committed(5)
    assert replication.auction_snapshot(AUCTION_ID) == AuctionSnapshot(original_result.auction, 5)
    replication.apply_committed(6)
    reopened = SQLiteReplication(SQLiteStorage.open(path), machine)
    read_result = reopened.result_at(3)
    assert read_result == original_result
    assert read_result.committed_log_index == 2
    read_result.ClearField("committed_log_index")
    read_result.auction.highest_bid_lkr = 1
    read_snapshot = reopened.auction_snapshot(AUCTION_ID)
    assert read_snapshot == AuctionSnapshot(original_result.auction, 6)
    read_snapshot.auction.ClearField("highest_bidder_name")
    record = reopened.recorded_request("bid")
    assert record == RecordedRequest(original.bid, original_result)
    assert record.command.HasField("bidder_name")
    record.command.ClearField("bidder_name")
    record.result.ClearField("auction")

    assert tuple(reopened.result_at(i) for i in range(1, 10)) == (
        create_result, original_result, original_result, conflict_result, low_result, None, None, None, None,
    )
    assert reopened.auction_snapshot(AUCTION_ID) == AuctionSnapshot(original_result.auction, 6)
    assert reopened.auction_snapshot("missing") == AuctionSnapshot(None, 6)
    assert reopened.recorded_request("create") == RecordedRequest(create.create, create_result)
    assert reopened.recorded_request("bid") == RecordedRequest(original.bid, original_result)
    assert reopened.recorded_request("low") == RecordedRequest(low.bid, low_result)
    assert reopened.recorded_request("pending") is None
    assert reopened.recorded_request("tail") is None
    assert reopened.progress() == LogProgress(8, 2, 7, 6)
    assert reopened.entries_from(1, limit=8) == entries
    assert seen == [1, 2, 3, 4, 5, 6]


@pytest.mark.parametrize(("sql", "message"), [
    ("UPDATE replication_progress SET last_applied = 0", "exceeds last_applied"),
    ("DELETE FROM applied_results", "Missing original applied result"),
])
def test_local_reads_propagate_persisted_request_errors(
    storage: SQLiteStorage, path: Path, sql: str, message: str
) -> None:
    replication = SQLiteReplication(storage, ScriptedMachine(accept_bid))
    replication.append_local(bid(1, "bid", 60_000))
    replication.advance_commit(1)
    replication.apply_committed(1)
    with closing(sqlite3.connect(path)) as connection, connection:
        connection.execute(sql)
    with pytest.raises(StorageError, match=message):
        replication.recorded_request("bid")
    if sql.startswith("DELETE"):
        with pytest.raises(StorageError, match="Missing result for applied mutation"):
            replication.result_at(1)


def test_local_reads_remain_available_and_coherent_during_application(storage: SQLiteStorage) -> None:
    staged = Event()
    finish = Event()
    original, later = bid(1, "first", 60_000), bid(2, "later", 70_000)

    def script(entry: cluster.LogEntry, tx: AuctionTransaction) -> auction.ClientResult:
        result = accept_bid(entry, tx)
        if entry.log_index == 2:
            staged.set()
            assert finish.wait(timeout=10)
        return result

    replication = SQLiteReplication(storage, ScriptedMachine(script))
    replication.merge_entries(0, 0, (original, later))
    replication.advance_commit(2)
    replication.apply_committed(1)
    with ThreadPoolExecutor(max_workers=2) as executor:
        writer = executor.submit(replication.apply_committed, 2)
        try:
            assert staged.wait(timeout=10)
            reads = executor.submit(lambda: (
                replication.auction_snapshot(AUCTION_ID),
                replication.result_at(2),
                replication.recorded_request("later"),
            ))
            assert reads.result(timeout=5) == (AuctionSnapshot(accepted(original).auction, 1), None, None)
        finally:
            finish.set()
        assert writer.result(timeout=10) is None
    assert replication.auction_snapshot(AUCTION_ID) == AuctionSnapshot(accepted(later).auction, 2)
    assert replication.result_at(2) == accepted(later)
    assert replication.recorded_request("later") == RecordedRequest(later.bid, accepted(later))


@pytest.mark.parametrize(("method", "argument", "table"), [
    ("result_at", 1, "applied_results"),
    ("auction_snapshot", AUCTION_ID, "auctions"),
    ("recorded_request", "bid", "processed_requests"),
])
def test_local_reads_propagate_sqlite_read_failures(
    storage: SQLiteStorage, monkeypatch: pytest.MonkeyPatch, method: str, argument: object, table: str
) -> None:
    replication = SQLiteReplication(storage, ScriptedMachine(accept_bid))
    replication.append_local(bid(1, "bid", 60_000))
    replication.advance_commit(1)
    replication.apply_committed(1)
    read = getattr(replication, method)
    before = read(argument)
    assert before is not None
    connect = sqlite3.connect

    def connect_with_denied_read(*args, **kwargs) -> sqlite3.Connection:
        connection = connect(*args, **kwargs)

        def authorize(action, name, *_):
            if action == sqlite3.SQLITE_READ and name == table:
                return sqlite3.SQLITE_DENY
            return sqlite3.SQLITE_OK

        connection.set_authorizer(authorize)
        return connection

    with monkeypatch.context() as patch:
        patch.setattr(sqlite3, "connect", connect_with_denied_read)
        with pytest.raises(StorageError) as caught:
            read(argument)
    assert isinstance(caught.value.__cause__, sqlite3.Error)
    assert read(argument) == before
