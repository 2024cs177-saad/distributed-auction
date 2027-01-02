"""Concurrent local storage integration tests using independent SQLite connections."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
import sqlite3
from threading import Barrier, Event

import pytest

from proto import auction_pb2 as auction
from proto import cluster_pb2 as cluster
from src.contracts import AuctionSnapshot, AuctionTransaction, LogProgress, MergeResult, RecordedRequest, StorageError
from src.replication import SQLiteReplication
from src.storage import SQLiteStorage, _RaftLog
from tests.integration.storage_scenarios import (
    AUCTION_ID, ScriptedMachine, accept_bid, accepted, bid,
)

_WAIT = 15


def seed(path: Path, *, stored: int, committed: int) -> tuple[SQLiteStorage, tuple[cluster.LogEntry, ...]]:
    entries = tuple(bid(index, f"r{index}", 50_000 + 1_000 * index) for index in range(1, stored + 1))
    storage = SQLiteStorage.create(path, timeout_seconds=_WAIT)
    storage.append_entries(entries)
    storage.advance_commit(committed)
    return storage, entries


def test_many_workers_apply_each_committed_index_once_and_in_log_order(tmp_path: Path) -> None:
    path = tmp_path / "many-writers.sqlite3"
    storage, entries = seed(path, stored=12, committed=10)
    worker_count = 4
    ready = Barrier(worker_count)
    callback_order = []

    def observe(entry: cluster.LogEntry, tx: AuctionTransaction) -> auction.ClientResult:
        # The callback runs inside the SQLite writer lock, unlike a future's return.
        callback_order.append(entry.log_index)
        return accept_bid(entry, tx)

    def apply_pending() -> list[int]:
        node = SQLiteStorage.open(path, timeout_seconds=_WAIT)
        machine = ScriptedMachine(observe)
        ready.wait(timeout=_WAIT)
        applied = []
        for _ in range(len(entries) + 1):
            index = node.apply_next_committed(machine)
            if index is None:
                return applied
            applied.append(index)
        raise AssertionError("Application worker did not reach the commit watermark")

    with ThreadPoolExecutor(max_workers=worker_count) as executor:
        futures = [executor.submit(apply_pending) for _ in range(worker_count)]
        returned = [index for future in futures for index in future.result(timeout=_WAIT * 2)]

    expected = list(range(1, 11))
    assert callback_order == expected
    assert sorted(returned) == expected
    assert storage.progress() == LogProgress(12, 2, 10, 10)
    assert storage.entries_from(1, limit=12) == entries
    for entry in entries[:10]:
        response = accepted(entry)
        assert storage.result_at(entry.log_index) == response
        assert storage.recorded_request(entry.bid.request_id) == RecordedRequest(entry.bid, response)
    for entry in entries[10:]:
        assert storage.result_at(entry.log_index) is None
        assert storage.recorded_request(entry.bid.request_id) is None
    with closing(sqlite3.connect(path)) as conn:
        assert conn.execute(
            "SELECT request_id, original_log_index FROM processed_requests ORDER BY original_log_index"
        ).fetchall() == [(f"r{index}", index) for index in expected]


def test_concurrent_readers_see_complete_snapshots_at_each_application(tmp_path: Path) -> None:
    path = tmp_path / "readers.sqlite3"
    storage, entries = seed(path, stored=4, committed=4)
    staged = Barrier(3)
    previous_checked = Barrier(3)
    durable = Barrier(3)
    expected = [AuctionSnapshot(None, 0)] + [
        AuctionSnapshot(accepted(entry).auction, entry.log_index) for entry in entries
    ]

    def abort_barriers() -> None:
        for barrier in (staged, previous_checked, durable):
            barrier.abort()

    def stage(entry: cluster.LogEntry, tx: AuctionTransaction) -> auction.ClientResult:
        response = accept_bid(entry, tx)
        staged.wait(timeout=_WAIT)
        previous_checked.wait(timeout=_WAIT)
        return response

    def write() -> None:
        try:
            node = SQLiteStorage.open(path, timeout_seconds=_WAIT)
            machine = ScriptedMachine(stage)
            for index in range(1, len(entries) + 1):
                assert node.apply_next_committed(machine) == index
                durable.wait(timeout=_WAIT)
            assert node.apply_next_committed(machine) is None
        except BaseException:
            abort_barriers()
            raise

    def read() -> list[tuple[AuctionSnapshot, AuctionSnapshot]]:
        try:
            node = SQLiteStorage.open(path, timeout_seconds=_WAIT)
            observations = []
            for _ in entries:
                staged.wait(timeout=_WAIT)
                before = node.auction_snapshot(AUCTION_ID)
                previous_checked.wait(timeout=_WAIT)
                durable.wait(timeout=_WAIT)
                after = node.auction_snapshot(AUCTION_ID)
                observations.append((before, after))
            return observations
        except BaseException:
            abort_barriers()
            raise

    with ThreadPoolExecutor(max_workers=3) as executor:
        writer = executor.submit(write)
        readers = [executor.submit(read) for _ in range(2)]
        writer.result(timeout=_WAIT * 2)
        for reader in readers:
            assert reader.result(timeout=_WAIT * 2) == list(zip(expected, expected[1:]))

    assert storage.auction_snapshot(AUCTION_ID) == expected[-1]
    assert storage.progress() == LogProgress(4, 2, 4, 4)


def test_commitment_and_application_keep_watermarks_ordered(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "commit-and-apply.sqlite3"
    storage, entries = seed(path, stored=6, committed=1)
    staged = Event()
    attempting_commit = Event()
    finish_application = Event()
    connect = sqlite3.connect

    def trace(statement: str) -> None:
        if staged.is_set() and statement.strip().upper() == "BEGIN IMMEDIATE":
            attempting_commit.set()

    def traced_connection(*args, **kwargs) -> sqlite3.Connection:
        conn = connect(*args, **kwargs)
        conn.set_trace_callback(trace)
        return conn

    monkeypatch.setattr(sqlite3, "connect", traced_connection)

    def observe(node: SQLiteStorage) -> LogProgress:
        progress = node.progress()
        assert 0 <= progress.last_applied <= progress.commit_index <= progress.last_log_index
        return progress

    def pause_first(entry: cluster.LogEntry, tx: AuctionTransaction) -> auction.ClientResult:
        result = accept_bid(entry, tx)
        staged.set()
        assert finish_application.wait(timeout=_WAIT)
        return result

    def commit() -> list[LogProgress]:
        node = SQLiteStorage.open(path, timeout_seconds=_WAIT)
        snapshots = []
        for target in (4, 1, 4):
            node.advance_commit(target)
            snapshots.append(observe(node))
        return snapshots

    with ThreadPoolExecutor(max_workers=2) as executor:
        application = executor.submit(storage.apply_next_committed, ScriptedMachine(pause_first))
        try:
            assert staged.wait(timeout=_WAIT)
            commitment = executor.submit(commit)
            assert attempting_commit.wait(timeout=_WAIT)
            observed = observe(storage)
        finally:
            finish_application.set()
        assert application.result(timeout=_WAIT * 2) == 1
        assert commitment.result(timeout=_WAIT * 2) == [LogProgress(6, 2, 4, 1)] * 3

    # The commit notification could not pass the open application transaction.
    assert observed == LogProgress(6, 2, 1, 0)
    machine = ScriptedMachine(accept_bid)
    for index in range(2, 5):
        assert storage.apply_next_committed(machine) == index
        assert observe(storage) == LogProgress(6, 2, 4, index)
    assert storage.apply_next_committed(machine) is None
    assert storage.entries_from(5, limit=2) == entries[4:]
    assert storage.result_at(5) is None
    assert storage.result_at(6) is None


def test_independent_writer_cannot_replace_entries_between_merge_and_commit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    path = tmp_path / "atomic-follower.sqlite3"
    storage, entries = seed(path, stored=3, committed=1)
    competitor = SQLiteStorage.open(path, timeout_seconds=0)
    repl = SQLiteReplication(storage, ScriptedMachine(accept_bid))
    incoming = bid(2, "replacement", 80_000)
    incoming.term = 3
    competing = bid(2, "competing", 90_000)
    competing.term = 4
    advance_commit = _RaftLog.advance_commit

    def attempt_replacement_before_commit(log: _RaftLog, target: int) -> None:
        assert log.entry_at(2) == incoming  # The reconciliation is staged.
        with pytest.raises(StorageError) as caught:
            competitor.replace_suffix(2, (competing,))
        assert caught.value.__cause__.sqlite_errorcode == sqlite3.SQLITE_BUSY
        assert competitor.entries_from(1, limit=3) == entries
        assert competitor.progress() == LogProgress(3, 2, 1, 0)
        advance_commit(log, target)

    monkeypatch.setattr(_RaftLog, "advance_commit", attempt_replacement_before_commit)
    assert repl.reconcile_follower(1, 2, (incoming,), 9) == MergeResult(True, 2)
    with pytest.raises(ValueError, match="committed"):
        competitor.replace_suffix(2, (competing,))
    assert competitor.entries_from(1, limit=3) == (entries[0], incoming)
    assert competitor.progress() == LogProgress(2, 3, 2, 0)


def test_satisfied_follower_heartbeat_does_not_wait_for_background_application(tmp_path: Path) -> None:
    path = tmp_path / "heartbeat-and-apply.sqlite3"
    _, entries = seed(path, stored=3, committed=1)
    storage = SQLiteStorage.open(path, timeout_seconds=0)
    entered = Event()
    finish = Event()
    applied = []

    def pause_first(entry: cluster.LogEntry, tx: AuctionTransaction) -> auction.ClientResult:
        applied.append(entry.log_index)
        if entry.log_index == 1:
            entered.set()
            assert finish.wait(timeout=_WAIT)
        return accept_bid(entry, tx)

    repl = SQLiteReplication(storage, ScriptedMachine(pause_first))
    with ThreadPoolExecutor(max_workers=1) as executor:
        application = executor.submit(repl.apply_committed, 1)
        try:
            assert entered.wait(timeout=_WAIT)
            # The leader's higher commit is bounded by this heartbeat's match.
            assert repl.reconcile_follower(1, 2, (), 3) == MergeResult(True, 1)
            assert repl.progress() == LogProgress(3, 2, 1, 0)
        finally:
            finish.set()
        application.result(timeout=_WAIT)

    assert repl.reconcile_follower(2, 2, (), 3) == MergeResult(True, 2)
    assert repl.progress() == LogProgress(3, 2, 2, 1)
    assert applied == [1]
    repl.apply_committed(2)
    assert applied == [1, 2]
    assert repl.entries_from(1, limit=3) == entries
