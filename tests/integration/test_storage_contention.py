"""Heartbeats and votes must not wait while the database is being written."""

from collections.abc import Iterator, Sequence
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from pathlib import Path
import sqlite3

import pytest

from proto import cluster_pb2 as cluster
from src.contracts import HardState, LogProgress, MergeResult
from src.election import RaftConsensus
from src.storage import SQLiteStorage
from tests.unit.fakes import FakeFailureMonitor, FakeLogicalClock

# Far less than the five seconds that SQLite waits for a lock before it gives up.
SOON = 2.0


class StorageLog:
    """The parts of Replication that a follower needs, on a real database."""

    def __init__(self, storage: SQLiteStorage) -> None:
        self._storage = storage

    def progress(self) -> LogProgress:
        return self._storage.progress()

    def term_at(self, index: int) -> int | None:
        return self._storage.term_at(index)

    def matches_prefix(self, index: int, term: int) -> bool:
        return self._storage.term_at(index) == term

    def merge_entries(
        self, prev_index: int, prev_term: int, entries: Sequence[cluster.LogEntry]
    ) -> MergeResult:
        with self._storage.log_write_transaction() as log:
            if log.term_at(prev_index) != prev_term:
                return MergeResult(False, None)
            log.append_entries(entries)
        return MergeResult(True, prev_index + len(entries))

    def advance_commit(self, through_index: int) -> None:
        self._storage.advance_commit(through_index)


@contextmanager
def being_written(path: Path) -> Iterator[None]:
    """Hold the write lock, like applying an entry does."""
    with closing(sqlite3.connect(path, isolation_level=None)) as connection:
        connection.execute("BEGIN IMMEDIATE")
        yield
        connection.execute("ROLLBACK")


@pytest.fixture
def path(tmp_path: Path) -> Path:
    return tmp_path / "n1.sqlite3"


@pytest.fixture
def storage(path: Path) -> SQLiteStorage:
    return SQLiteStorage.create(path)


@pytest.fixture
def follower(storage: SQLiteStorage) -> RaftConsensus:
    """n1 follows n2 in term 1 and has saved entries 1 and 2."""
    node = RaftConsensus(
        "n1", ["n2", "n3"], hard_state_store=storage, replication=StorageLog(storage),
        clock=FakeLogicalClock(), monitor=FakeFailureMonitor(), transport=None,
        run_in_background=lambda task: None,
    )
    assert node.handle_append_entries(message(entry(1), entry(2))).success
    return node


def entry(index: int) -> cluster.LogEntry:
    return cluster.LogEntry(log_index=index, term=1, no_op=cluster.NoOp())


def message(*entries, after: int = 0, after_term: int | None = None, commit: int = 0):
    prev_term = min(after, 1) if after_term is None else after_term
    return cluster.AppendEntriesRequest(
        term=1, leader_id="n2", prev_log_index=after, prev_log_term=prev_term,
        entries=entries, leader_commit=commit,
    )


def test_empty_heartbeats_and_refused_votes_do_not_wait_for_a_writer(path, follower) -> None:
    outdated = cluster.RequestVoteRequest(term=1, candidate_id="n3")  # Its log is empty.
    with ThreadPoolExecutor() as pool, being_written(path):
        heartbeats = [
            pool.submit(follower.handle_append_entries, message(after=after)) for after in (2, 1, 0)
        ]
        vote = pool.submit(follower.handle_request_vote, outdated)
        status = pool.submit(follower.status)
        confirmed = [heartbeat.result(SOON).match_index for heartbeat in heartbeats]
        assert not vote.result(SOON).vote_granted
        assert status.result(SOON).last_log_index == 2
    assert confirmed == [2, 1, 0]


@pytest.mark.parametrize(("after", "after_term"), [(3, 1), (9, 1)])
def test_empty_heartbeat_past_the_log_is_refused_without_waiting(
    path, follower, after, after_term
) -> None:
    with ThreadPoolExecutor() as pool, being_written(path):
        request = message(after=after, after_term=after_term)
        response = pool.submit(follower.handle_append_entries, request).result(SOON)
    assert not response.success
    assert not response.HasField("match_index")


def test_entries_commits_and_votes_are_on_disk_before_the_reply(
    path, storage, follower
) -> None:
    """These must wait for the writer, because the reply promises that they are saved."""
    better = cluster.RequestVoteRequest(
        term=2, candidate_id="n3", last_log_index=9, last_log_term=1
    )
    for handle, request in [
        (follower.handle_append_entries, message(entry(3), after=2)),
        (follower.handle_append_entries, message(after=3, commit=3)),
        (follower.handle_request_vote, better),
    ]:
        with ThreadPoolExecutor() as pool:
            with being_written(path):
                reply = pool.submit(handle, request)
                with pytest.raises(TimeoutError):
                    reply.result(0.1)
            reply.result(10)
    assert storage.progress() == LogProgress(3, 1, 3, 0)
    assert storage.load_hard_state() == HardState(2, "n3")
