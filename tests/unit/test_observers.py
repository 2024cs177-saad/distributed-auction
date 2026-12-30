"""The thread helpers must notice real problems and must not raise false alarms."""

import threading

import pytest

from proto import cluster_pb2 as cluster
from tests.unit.observers import BackgroundCalls, LeadershipRecord, RecordedLog

NO_OP = cluster.LogEntry(log_index=1, term=4, logical_clock=5, no_op=cluster.NoOp())


def test_two_leaders_in_one_term_are_noticed_even_with_equal_clocks() -> None:
    record = LeadershipRecord()
    RecordedLog("n1", record).append_local(NO_OP)
    record.check_one_leader_per_term()
    RecordedLog("n2", record).append_local(NO_OP)
    with pytest.raises(AssertionError):
        record.check_one_leader_per_term()


def test_copied_no_op_does_not_look_like_another_leader() -> None:
    record = LeadershipRecord()
    RecordedLog("n1", record).append_local(NO_OP)
    for follower in ("n2", "n3"):
        log = RecordedLog(follower, record)
        assert log.merge_entries(0, 0, [NO_OP]).matched
        assert log.progress().last_log_index == 1
    record.check_one_leader_per_term()


def test_a_run_without_any_leader_is_not_a_success() -> None:
    with pytest.raises(AssertionError, match="no node ever became leader"):
        LeadershipRecord().check_one_leader_per_term()


def test_wait_includes_calls_started_by_other_calls() -> None:
    calls, release, finished = BackgroundCalls(), threading.Event(), []

    def inner() -> None:
        assert release.wait(timeout=5)
        finished.append("inner")

    calls.run(lambda: calls.run(inner))
    with pytest.raises(AssertionError, match="1 background calls still run"):
        calls.wait(timeout=0.05)
    release.set()
    calls.wait()
    assert finished == ["inner"]


def test_an_error_in_a_background_call_fails_the_test() -> None:
    calls = BackgroundCalls()

    def fail() -> None:
        raise KeyError("n9")

    calls.run(fail)
    with pytest.raises(AssertionError, match="n9") as caught:
        calls.wait()
    assert isinstance(caught.value.__cause__, KeyError)
