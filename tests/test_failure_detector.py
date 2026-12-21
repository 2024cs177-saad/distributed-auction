from unittest.mock import Mock

from src.failure_detector import FailureDetector


def test_timeout_starts_at_three_seconds():
    clock = Mock(return_value=0)
    detector = FailureDetector(timeout=3, clock=clock)

    clock.return_value = 2.9
    assert not detector.has_timed_out()

    clock.return_value = 3
    assert detector.has_timed_out()


def test_heartbeat_restarts_timer():
    clock = Mock(return_value=0)
    detector = FailureDetector(timeout=3, clock=clock)

    clock.return_value = 2
    detector.receive_heartbeat()

    clock.return_value = 4
    assert not detector.has_timed_out()

    clock.return_value = 5
    assert detector.has_timed_out()


def test_heartbeat_clears_suspicion():
    clock = Mock(return_value=0)
    detector = FailureDetector(timeout=3, clock=clock)

    clock.return_value = 4
    assert detector.has_timed_out()

    detector.receive_heartbeat()
    assert not detector.has_timed_out()
