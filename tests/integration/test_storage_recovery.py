"""Storage-only recovery tests, including abrupt exits of isolated Python workers."""

from contextlib import closing
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
from typing import NoReturn
from unittest.mock import patch

import pytest

from proto import auction_pb2 as auction
from proto import cluster_pb2 as cluster
from src.contracts import (
    AuctionSnapshot, AuctionTransaction, HardState, LogProgress, MergeResult, RecordedRequest, StorageError,
)
from src.replication import SQLiteReplication
from src.storage import SQLiteStorage
from tests.integration.storage_scenarios import (
    ALICE_UUID, AUCTION_ID, ScriptedMachine, accept_bid, accepted, bid, outcome,
)

_ROOT = Path(__file__).resolve().parents[2]
_CRASH_EXIT = 23
_HARD_STATE = HardState(4, "n2")


def mixed_history() -> tuple[cluster.LogEntry, ...]:
    return (
        bid(1, "r1", 60_000),
        bid(2, "r2", 55_000),
        bid(3, "r1", 60_000),
        bid(4, "r1", 65_000),
        cluster.LogEntry(log_index=5, term=2, logical_clock=105, no_op=cluster.NoOp()),
        bid(6, "r6", 70_000, bidder_id=ALICE_UUID, name="Alice"),
        bid(7, "r7", 75_000),
        bid(8, "r8", 80_000),
    )


def scripted_outcome(entry: cluster.LogEntry, tx: AuctionTransaction) -> auction.ClientResult | None:
    """Pick predetermined outcomes by index, not by evaluating auction rules."""
    if entry.log_index == 1 or entry.log_index == 6:
        return accept_bid(entry, tx)
    if entry.log_index == 2:
        rejected = outcome(entry, auction.RESULT_CODE_BID_TOO_LOW)
        tx.put_request("r2", RecordedRequest(entry.bid, rejected))
        return rejected
    if entry.log_index == 3:
        original = tx.get_request("r1")
        assert original is not None
        return original.result
    if entry.log_index == 4:
        return outcome(entry, auction.RESULT_CODE_ID_CONFLICT)
    assert entry.log_index == 5 and entry.WhichOneof("command") == "no_op"
    return None


def seed(path: Path, entries: tuple[cluster.LogEntry, ...], commit: int) -> SQLiteStorage:
    storage = SQLiteStorage.create(path)
    storage.save_hard_state(_HARD_STATE)
    storage.append_entries(entries)
    storage.advance_commit(commit)
    return storage


def apply_range(storage: SQLiteStorage, machine: ScriptedMachine, indexes: range) -> None:
    """Bounded test driver; it neither discovers nor decides a commit watermark."""
    for index in indexes:
        assert storage.apply_next_committed(machine) == index


def result_indexes(path: Path) -> list[int]:
    # Public result_at intentionally hides unapplied rows; check for physical orphans too.
    with closing(sqlite3.connect(path)) as conn:
        return [index for (index,) in conn.execute("SELECT log_index FROM applied_results ORDER BY log_index")]


@pytest.mark.parametrize("failure", ["UPDATE", "COMMIT"])
def test_failed_follower_reconciliation_rolls_back_and_can_be_retried(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, failure: str,
) -> None:
    path = tmp_path / "follower-recovery.sqlite3"
    original = tuple(bid(index, f"r{index}", 60_000 + index) for index in range(1, 4))
    storage = seed(path, original, commit=1)
    applied = []

    def apply(entry: cluster.LogEntry, tx: AuctionTransaction) -> auction.ClientResult:
        applied.append(entry.log_index)
        return accept_bid(entry, tx)

    machine = ScriptedMachine(apply)
    assert storage.apply_next_committed(machine) == 1
    incoming = bid(2, "replacement", 80_000)
    incoming.term = 3
    connect = sqlite3.connect
    denials = []

    def connect_with_failure(*args, **kwargs) -> sqlite3.Connection:
        connection = connect(*args, **kwargs)
        updating_commit = False

        def authorize(action: int, name: str | None, column: str | None, *_: object) -> int:
            nonlocal updating_commit
            if action == sqlite3.SQLITE_UPDATE and (name, column) == ("replication_progress", "commit_index"):
                updating_commit = True
                if failure == "UPDATE":
                    denials.append("UPDATE")
                    return sqlite3.SQLITE_DENY
            if updating_commit and failure == "COMMIT" and action == sqlite3.SQLITE_TRANSACTION and name == "COMMIT":
                denials.append("COMMIT")
                return sqlite3.SQLITE_DENY
            return sqlite3.SQLITE_OK

        connection.set_authorizer(authorize)
        return connection

    repl = SQLiteReplication(storage, machine)
    with monkeypatch.context() as patched:
        patched.setattr(sqlite3, "connect", connect_with_failure)
        with pytest.raises(StorageError, match="not authorized") as caught:
            repl.reconcile_follower(1, 2, (incoming,), 9)
    assert isinstance(caught.value.__cause__, sqlite3.Error)
    assert denials == [failure]

    reopened = SQLiteStorage.open(path)
    assert reopened.entries_from(1, limit=4) == original
    assert reopened.progress() == LogProgress(3, 2, 1, 1)
    assert result_indexes(path) == [1]
    retry = SQLiteReplication(reopened, machine)
    assert retry.reconcile_follower(1, 2, (incoming,), 9) == MergeResult(True, 2)
    durable = SQLiteStorage.open(path)
    assert durable.entries_from(1, limit=4) == (original[0], incoming)
    assert durable.progress() == LogProgress(2, 3, 2, 1)
    assert applied == [1]
    replay = SQLiteReplication(durable, machine)
    replay.apply_committed(2)
    assert replay.reconcile_follower(1, 2, (incoming,), 9) == MergeResult(True, 2)
    replay.apply_committed(2)
    assert applied == [1, 2]
    assert result_indexes(path) == [1, 2]
    assert durable.result_at(2) == accepted(incoming)


def test_reopen_preserves_mixed_progress_until_explicit_recovery(tmp_path: Path) -> None:
    path = tmp_path / "mixed.sqlite3"
    entries = mixed_history()
    storage = SQLiteStorage.create(path)
    storage.save_hard_state(_HARD_STATE)
    replication = SQLiteReplication(storage, ScriptedMachine(scripted_outcome))
    assert replication.reconcile_follower(0, 0, entries, 6) == MergeResult(True, 8)
    assert replication.progress() == LogProgress(8, 2, 6, 0)
    assert result_indexes(path) == []
    replication.apply_committed(2)
    original = RecordedRequest(entries[0].bid, accepted(entries[0]))
    rejected = RecordedRequest(entries[1].bid, outcome(entries[1], auction.RESULT_CODE_BID_TOO_LOW))

    reopened = SQLiteStorage.open(path)
    assert reopened.entries_from(1, limit=8) == entries
    assert reopened.load_hard_state() == _HARD_STATE
    assert reopened.auction_snapshot(AUCTION_ID) == AuctionSnapshot(accepted(entries[0]).auction, 2)
    assert reopened.recorded_request("r1") == original
    assert reopened.recorded_request("r2") == rejected
    assert reopened.recorded_request("r6") is None
    for index in range(3, 9):
        assert reopened.result_at(index) is None

    invoked = []

    def observe(entry: cluster.LogEntry, tx: AuctionTransaction) -> auction.ClientResult | None:
        invoked.append(entry.log_index)
        return scripted_outcome(entry, tx)

    recovery = ScriptedMachine(observe)
    resumed = SQLiteReplication(reopened, recovery)
    progress = resumed.validated_progress()
    assert progress == LogProgress(8, 2, 6, 2)
    assert invoked == []
    resumed.apply_committed(progress.commit_index)
    assert invoked == [3, 4, 5, 6]

    final = SQLiteStorage.open(path)
    replay = SQLiteReplication(final, recovery)
    progress = replay.validated_progress()
    assert progress == LogProgress(8, 2, 6, 6)
    replay.apply_committed(progress.commit_index)
    assert final.load_hard_state() == _HARD_STATE
    assert final.auction_snapshot(AUCTION_ID) == AuctionSnapshot(accepted(entries[5]).auction, 6)
    assert final.entries_from(1, limit=8) == entries
    assert final.recorded_request("r1") == original
    assert final.recorded_request("r2") == rejected
    assert final.result_at(1) == final.result_at(3) == original.result
    assert final.result_at(2) == rejected.result
    assert final.result_at(4) == outcome(entries[3], auction.RESULT_CODE_ID_CONFLICT)
    assert final.result_at(5) is None
    assert final.result_at(6) == accepted(entries[5])
    assert final.recorded_request("r6") == RecordedRequest(entries[5].bid, accepted(entries[5]))
    assert final.result_at(7) is None
    assert final.result_at(8) is None
    assert result_indexes(path) == [1, 2, 3, 4, 6]
    assert invoked == [3, 4, 5, 6]


def test_empty_log_restarts_preserve_vote_without_applying(tmp_path: Path) -> None:
    path = tmp_path / "empty-recovery.sqlite3"
    SQLiteStorage.create(path).save_hard_state(_HARD_STATE)

    def unexpected_apply(entry: cluster.LogEntry, tx: AuctionTransaction) -> None:
        pytest.fail(f"Empty startup passed entry {entry.log_index} to the callback")

    machine = ScriptedMachine(unexpected_apply)
    for _ in range(2):
        storage = SQLiteStorage.open(path)
        replication = SQLiteReplication(storage, machine)
        assert storage.load_hard_state() == _HARD_STATE
        progress = replication.validated_progress()
        assert progress == LogProgress(0, 0, 0, 0)
        replication.apply_committed(progress.commit_index)
        assert storage.progress() == progress
        assert storage.entries_from(1, limit=1) == ()
        assert result_indexes(path) == []


def test_duplicate_and_rejected_outcomes_keep_their_indexes_across_restarts(tmp_path: Path) -> None:
    path = tmp_path / "requests.sqlite3"
    entries = mixed_history()
    machine = ScriptedMachine(scripted_outcome)
    storage = seed(path, entries, commit=6)
    apply_range(storage, machine, range(1, 3))
    first = RecordedRequest(entries[0].bid, accepted(entries[0]))
    rejected = RecordedRequest(entries[1].bid, outcome(entries[1], auction.RESULT_CODE_BID_TOO_LOW))

    storage = SQLiteStorage.open(path)
    assert storage.recorded_request("r2") == rejected
    assert storage.result_at(2) == rejected.result
    assert storage.auction_snapshot(AUCTION_ID) == AuctionSnapshot(first.result.auction, 2)
    apply_range(storage, machine, range(3, 5))

    storage = SQLiteStorage.open(path)
    assert storage.progress() == LogProgress(8, 2, 6, 4)
    assert storage.recorded_request("r1") == first
    assert storage.result_at(1) == first.result
    assert storage.result_at(3) == first.result
    assert storage.result_at(3).committed_log_index == 1
    assert storage.result_at(4) == outcome(entries[3], auction.RESULT_CODE_ID_CONFLICT)
    assert storage.result_at(4).committed_log_index == 4
    assert storage.auction_snapshot(AUCTION_ID) == AuctionSnapshot(first.result.auction, 4)
    assert storage.apply_next_committed(machine) == 5
    assert storage.result_at(5) is None
    assert result_indexes(path) == [1, 2, 3, 4]
    with closing(sqlite3.connect(path)) as conn:
        assert conn.execute(
            "SELECT request_id, original_log_index FROM processed_requests ORDER BY original_log_index"
        ).fetchall() == [("r1", 1), ("r2", 2)]
    assert storage.auction_snapshot(AUCTION_ID) == AuctionSnapshot(first.result.auction, 5)
    assert storage.apply_next_committed(machine) == 6

    storage = SQLiteStorage.open(path)
    assert storage.recorded_request("r1") == first
    assert storage.recorded_request("r2") == rejected
    assert storage.recorded_request("r6") == RecordedRequest(entries[5].bid, accepted(entries[5]))
    assert storage.result_at(6) == accepted(entries[5])
    assert storage.progress() == LogProgress(8, 2, 6, 6)
    assert result_indexes(path) == [1, 2, 3, 4, 6]


def crash_history() -> tuple[cluster.LogEntry, ...]:
    return (bid(1, "first", 60_000), bid(2, "pending", 70_000, bidder_id=ALICE_UUID, name="Alice"))


def run_crash_worker(path: Path, checkpoint: str) -> None:
    # run() kills and waits for the child on timeout; the parent never calls _exit().
    completed = subprocess.run(
        [sys.executable, "-m", "tests.integration.test_storage_recovery",
         "--crash-worker", str(path), checkpoint],
        cwd=_ROOT, capture_output=True, text=True, timeout=30, check=False,
    )
    assert completed.returncode == _CRASH_EXIT, (completed.stdout, completed.stderr)
    assert completed.stdout.splitlines() == [f"CHECKPOINT {checkpoint}"]


def worker_exit(checkpoint: str) -> NoReturn:
    if __name__ != "__main__":
        raise RuntimeError("Abrupt exit is only allowed in the isolated worker")
    print(f"CHECKPOINT {checkpoint}", flush=True)
    os._exit(_CRASH_EXIT)


def crash_worker(path: Path, checkpoint: str) -> None:
    """Only invoked by the guarded child entry point below."""
    if checkpoint == "hard-state":
        node = SQLiteStorage.create(path)
        node.save_hard_state(_HARD_STATE)
        worker_exit(checkpoint)

    if checkpoint == "replica-after-staging":
        node = seed(path, mixed_history(), commit=6)
        apply_range(node, ScriptedMachine(scripted_outcome), range(1, 6))
    else:
        node = seed(path, crash_history(), commit=2)
        if checkpoint == "before-application":
            worker_exit(checkpoint)
        assert node.apply_next_committed(ScriptedMachine(accept_bid)) == 1

    if checkpoint == "after-commit":
        assert node.apply_next_committed(ScriptedMachine(accept_bid)) == 2
        worker_exit(checkpoint)

    def interrupt(entry: cluster.LogEntry, tx: AuctionTransaction) -> auction.ClientResult:
        response = accepted(entry)
        tx.put_auction(response.auction)
        if checkpoint == "after-auction-write":
            worker_exit(checkpoint)
        tx.put_request(entry.bid.request_id, RecordedRequest(entry.bid, response))
        if checkpoint in {"after-request-result", "replica-after-staging"}:
            worker_exit(checkpoint)
        return response

    if checkpoint == "before-outer-commit":
        connect = sqlite3.connect
        progress_staged = False

        def trace(statement: str) -> None:
            nonlocal progress_staged
            if statement.startswith("UPDATE replication_progress SET last_applied"):
                progress_staged = True
            # SQLite traces the actual COMMIT before executing it. By then the
            # auction, result, mapping and last_applied UPDATE have all staged.
            if progress_staged and statement.strip().upper() == "COMMIT":
                worker_exit(checkpoint)

        def traced_connection(*args, **kwargs) -> sqlite3.Connection:
            connection = connect(*args, **kwargs)
            connection.set_trace_callback(trace)
            return connection

        with patch.object(sqlite3, "connect", traced_connection):
            node.apply_next_committed(ScriptedMachine(interrupt))
    else:
        node.apply_next_committed(ScriptedMachine(interrupt))
    raise AssertionError(f"Worker missed checkpoint {checkpoint}")


def test_process_exit_after_log_commit_leaves_entries_unapplied(tmp_path: Path) -> None:
    path = tmp_path / "before-apply.sqlite3"
    run_crash_worker(path, "before-application")
    reopened = SQLiteStorage.open(path)
    replication = SQLiteReplication(reopened, ScriptedMachine(accept_bid))
    progress = replication.validated_progress()
    assert progress == LogProgress(2, 2, 2, 0)
    assert reopened.load_hard_state() == _HARD_STATE
    assert reopened.entries_from(1, limit=2) == crash_history()
    assert reopened.auction_snapshot(AUCTION_ID) == AuctionSnapshot(None, 0)
    assert reopened.recorded_request("first") is None
    assert result_indexes(path) == []
    replication.apply_committed(progress.commit_index)
    assert reopened.progress() == LogProgress(2, 2, 2, 2)
    assert result_indexes(path) == [1, 2]


@pytest.mark.parametrize("checkpoint", [
    "after-auction-write", "after-request-result", "before-outer-commit",
])
def test_process_exit_during_application_does_not_leave_partial_state(
    tmp_path: Path, checkpoint: str
) -> None:
    path = tmp_path / "mid-application.sqlite3"
    run_crash_worker(path, checkpoint)
    first, pending = crash_history()
    reopened = SQLiteStorage.open(path)
    assert reopened.load_hard_state() == _HARD_STATE
    assert reopened.entries_from(1, limit=2) == (first, pending)
    assert reopened.auction_snapshot(AUCTION_ID) == AuctionSnapshot(accepted(first).auction, 1)
    assert reopened.recorded_request("first") == RecordedRequest(first.bid, accepted(first))
    assert reopened.recorded_request("pending") is None
    assert reopened.result_at(2) is None
    assert result_indexes(path) == [1]

    applied = []

    def apply(entry: cluster.LogEntry, tx: AuctionTransaction) -> auction.ClientResult:
        applied.append(entry.log_index)
        return accept_bid(entry, tx)

    replication = SQLiteReplication(reopened, ScriptedMachine(apply))
    progress = replication.validated_progress()
    assert progress == LogProgress(2, 2, 2, 1)
    assert applied == []
    replication.apply_committed(progress.commit_index)
    assert applied == [2]
    assert reopened.progress() == LogProgress(2, 2, 2, 2)
    assert reopened.auction_snapshot(AUCTION_ID) == AuctionSnapshot(accepted(pending).auction, 2)
    assert reopened.recorded_request("pending") == RecordedRequest(pending.bid, accepted(pending))
    assert reopened.result_at(2) == accepted(pending)
    assert result_indexes(path) == [1, 2]


def test_process_exit_after_application_commit_keeps_result_without_reapplying(tmp_path: Path) -> None:
    path = tmp_path / "after-apply.sqlite3"
    run_crash_worker(path, "after-commit")
    _, last = crash_history()
    reopened = SQLiteStorage.open(path)
    assert reopened.progress() == LogProgress(2, 2, 2, 2)
    assert reopened.auction_snapshot(AUCTION_ID) == AuctionSnapshot(accepted(last).auction, 2)
    assert reopened.recorded_request("pending") == RecordedRequest(last.bid, accepted(last))
    assert reopened.result_at(2) == accepted(last)

    def unexpected_apply(entry: cluster.LogEntry, tx: AuctionTransaction) -> None:
        pytest.fail(f"Already applied entry {entry.log_index} reached the callback")

    replication = SQLiteReplication(reopened, ScriptedMachine(unexpected_apply))
    replication.apply_committed(replication.validated_progress().commit_index)
    assert result_indexes(path) == [1, 2]


def test_hard_state_survives_abrupt_exit_and_still_rejects_invalid_updates(tmp_path: Path) -> None:
    path = tmp_path / "hard-state.sqlite3"
    run_crash_worker(path, "hard-state")
    storage = SQLiteStorage.open(path)
    assert storage.load_hard_state() == _HARD_STATE
    with pytest.raises(ValueError, match="same term"):
        storage.save_hard_state(HardState(4, "n3"))
    with pytest.raises(ValueError, match="cannot decrease"):
        storage.save_hard_state(HardState(3, "n2"))
    assert storage.load_hard_state() == _HARD_STATE
    storage.save_hard_state(HardState(5, "n3"))
    assert SQLiteStorage.open(path).load_hard_state() == HardState(5, "n3")


def test_three_independent_databases_converge_after_different_local_schedules(tmp_path: Path) -> None:
    entries = mixed_history()
    normal = seed(tmp_path / "n1.sqlite3", entries, commit=6)
    restart_path, crash_path = tmp_path / "n2.sqlite3", tmp_path / "n3.sqlite3"
    restarted = seed(restart_path, entries, commit=6)
    machine = ScriptedMachine(scripted_outcome)
    apply_range(normal, machine, range(1, 7))
    assert restarted.progress() == LogProgress(8, 2, 6, 0)
    apply_range(restarted, machine, range(1, 4))
    restarted = SQLiteStorage.open(restart_path)
    apply_range(restarted, machine, range(4, 7))

    run_crash_worker(crash_path, "replica-after-staging")
    recovered = SQLiteStorage.open(crash_path)
    assert recovered.progress() == LogProgress(8, 2, 6, 5)
    assert recovered.auction_snapshot(AUCTION_ID) == AuctionSnapshot(accepted(entries[0]).auction, 5)
    assert recovered.recorded_request("r6") is None
    assert result_indexes(crash_path) == [1, 2, 3, 4]
    apply_range(recovered, machine, range(6, 7))

    expected = AuctionSnapshot(accepted(entries[5]).auction, 6)
    for replica in (normal, restarted, recovered):
        assert replica.auction_snapshot(AUCTION_ID) == expected
        assert replica.progress() == LogProgress(8, 2, 6, 6)
        assert replica.entries_from(1, limit=6) == entries[:6]
        assert replica.apply_next_committed(machine) is None
        assert [replica.result_at(index) for index in range(1, 9)] == [
            normal.result_at(index) for index in range(1, 9)
        ]
        for request_id in ("r1", "r2", "r6", "r7", "r8"):
            assert replica.recorded_request(request_id) == normal.recorded_request(request_id)
    normal.advance_commit(7)
    assert normal.progress().commit_index == 7
    assert restarted.progress().commit_index == recovered.progress().commit_index == 6


if __name__ == "__main__":
    if len(sys.argv) != 4 or sys.argv[1] != "--crash-worker":
        raise SystemExit("This entry point is only for isolated crash tests")
    crash_worker(Path(sys.argv[2]), sys.argv[3])
