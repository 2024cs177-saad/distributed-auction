"""File-backed tests for durable election metadata."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
import sqlite3
from threading import Barrier

import pytest

from src.contracts import HardState, StorageError
from src.storage import SQLiteStorage


@pytest.fixture
def database(tmp_path: Path) -> Path:
    return tmp_path / "n1" / "auction.sqlite3"


@pytest.fixture
def storage(database: Path) -> SQLiteStorage:
    return SQLiteStorage.create(database)


def test_load_initial_hard_state(storage: SQLiteStorage) -> None:
    assert storage.load_hard_state() == HardState(0, None)


def test_save_first_term_and_record_first_vote(storage: SQLiteStorage) -> None:
    storage.save_hard_state(HardState(1, None))
    assert storage.load_hard_state() == HardState(1, None)

    vote = HardState(1, "candidate-west")
    storage.save_hard_state(vote)
    assert storage.load_hard_state() == vote


def test_resaving_identical_vote_is_allowed(storage: SQLiteStorage) -> None:
    vote = HardState(1, "n2")
    storage.save_hard_state(vote)
    for _ in range(3):
        storage.save_hard_state(vote)
        assert storage.load_hard_state() == vote


@pytest.mark.parametrize("candidate", [None, "n3"])
def test_higher_term_can_start_with_or_without_a_vote(
    storage: SQLiteStorage, candidate: str | None
) -> None:
    storage.save_hard_state(HardState(1, "n2"))
    next_state = HardState(3, candidate)
    storage.save_hard_state(next_state)
    assert storage.load_hard_state() == next_state


@pytest.mark.parametrize(
    ("requested", "message"),
    [
        pytest.param(HardState(2, "n2"), "cannot decrease", id="term-regression"),
        pytest.param(HardState(3, "n3"), "same term", id="change-vote"),
        pytest.param(HardState(3, None), "same term", id="clear-vote"),
    ],
)
def test_rejected_transition_preserves_previous_state(
    storage: SQLiteStorage, requested: HardState, message: str
) -> None:
    previous = HardState(3, "n2")
    storage.save_hard_state(previous)
    with pytest.raises(ValueError, match=message):
        storage.save_hard_state(requested)
    assert storage.load_hard_state() == previous


@pytest.mark.parametrize("term", [True, False, 4.0, "4", None, -1, 2**63])
def test_save_rejects_invalid_terms(storage: SQLiteStorage, term: object) -> None:
    previous = HardState(3, "n2")
    storage.save_hard_state(previous)
    with pytest.raises(ValueError, match="Term"):
        storage.save_hard_state(HardState(term, None))
    assert storage.load_hard_state() == previous


@pytest.mark.parametrize("candidate", ["", "  \t\n", "\u2003", 17, b"n3"])
def test_save_rejects_invalid_candidate_ids(storage: SQLiteStorage, candidate: object) -> None:
    previous = HardState(3, "n2")
    storage.save_hard_state(previous)
    with pytest.raises(ValueError, match="nonblank candidate ID"):
        storage.save_hard_state(HardState(4, candidate))
    assert storage.load_hard_state() == previous


def test_save_rejects_vote_in_term_zero(storage: SQLiteStorage) -> None:
    with pytest.raises(ValueError, match="Term zero"):
        storage.save_hard_state(HardState(0, "n2"))
    assert storage.load_hard_state() == HardState(0, None)


def test_term_and_vote_survive_reopen(storage: SQLiteStorage, database: Path) -> None:
    expected = HardState(2**63 - 1, "n3")
    storage.save_hard_state(expected)
    assert SQLiteStorage.open(database).load_hard_state() == expected


def test_missing_singleton_is_not_reseeded(storage: SQLiteStorage, database: Path) -> None:
    with closing(sqlite3.connect(database)) as conn, conn:
        conn.execute("DELETE FROM hard_state")

    with pytest.raises(StorageError, match="hard_state singleton"):
        storage.load_hard_state()
    with pytest.raises(StorageError, match="hard_state singleton"):
        storage.save_hard_state(HardState(1, "n2"))

    with closing(sqlite3.connect(database)) as conn:
        assert conn.execute("SELECT COUNT(*) FROM hard_state").fetchone() == (0,)


def test_invalid_persisted_vote_is_not_overwritten(storage: SQLiteStorage, database: Path) -> None:
    with closing(sqlite3.connect(database)) as conn, conn:
        conn.execute("UPDATE hard_state SET current_term = 1, voted_for = ?", (" \t",))

    with pytest.raises(StorageError, match="Invalid term or vote"):
        storage.load_hard_state()
    with pytest.raises(StorageError, match="Invalid term or vote"):
        storage.save_hard_state(HardState(2, "n3"))
    with pytest.raises(StorageError, match="Invalid term or vote"):
        SQLiteStorage.open(database)

    with closing(sqlite3.connect(database)) as conn:
        assert conn.execute("SELECT current_term, voted_for FROM hard_state").fetchone() == (1, " \t")


def test_failed_commit_rolls_back_both_fields(
    storage: SQLiteStorage, database: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    previous = HardState(1, "n2")
    storage.save_hard_state(previous)
    connect = sqlite3.connect
    connections = []
    transaction_statements = []

    def authorize(action: int, argument: str | None, *_: object) -> int:
        if action == sqlite3.SQLITE_TRANSACTION:
            transaction_statements.append(argument)
            if argument == "COMMIT":
                return sqlite3.SQLITE_DENY
        return sqlite3.SQLITE_OK

    def connect_with_commit_failure(*args, **kwargs) -> sqlite3.Connection:
        connection = connect(*args, **kwargs)
        connection.set_authorizer(authorize)
        connections.append(connection)
        return connection

    with monkeypatch.context() as patch:
        patch.setattr(sqlite3, "connect", connect_with_commit_failure)
        with pytest.raises(StorageError) as caught:
            storage.save_hard_state(HardState(2, "n3"))

    assert isinstance(caught.value.__cause__, sqlite3.Error)
    assert transaction_statements == ["BEGIN", "COMMIT", "ROLLBACK"]
    assert len(connections) == 1
    with pytest.raises(sqlite3.ProgrammingError, match="closed"):
        connections[0].execute("SELECT 1")
    assert SQLiteStorage.open(database).load_hard_state() == previous


def test_node_databases_can_record_different_votes_in_same_term(
    storage: SQLiteStorage, tmp_path: Path
) -> None:
    other = SQLiteStorage.create(tmp_path / "n2" / "auction.sqlite3")
    storage.save_hard_state(HardState(1, "n2"))
    other.save_hard_state(HardState(1, "n3"))
    assert storage.load_hard_state() == HardState(1, "n2")
    assert other.load_hard_state() == HardState(1, "n3")


def test_competing_writers_can_only_record_one_distinct_candidate(
    storage: SQLiteStorage, database: Path
) -> None:
    storage.save_hard_state(HardState(2, None))
    ready = Barrier(2)

    def compete(candidate: str) -> tuple[str, bool]:
        writer = SQLiteStorage.open(database, timeout_seconds=5)
        ready.wait(timeout=10)
        try:
            writer.save_hard_state(HardState(2, candidate))
        except ValueError as exc:
            assert "same term" in str(exc)
            return candidate, False
        return candidate, True

    with ThreadPoolExecutor(max_workers=2) as executor:
        outcomes = list(executor.map(compete, ("n2", "n3")))

    winners = [candidate for candidate, accepted in outcomes if accepted]
    assert len(winners) == 1
    assert SQLiteStorage.open(database).load_hard_state() == HardState(2, winners[0])
