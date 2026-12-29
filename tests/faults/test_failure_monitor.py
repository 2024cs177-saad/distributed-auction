import time

import pytest

from src.fault_tolerance import ClusterFailureMonitor


def create_monitor():
    return ClusterFailureMonitor(
        node_id="n1",
        peer_ids=["n1", "n2", "n3"],
        election_min=0.5,
        election_max=0.5,
        suspicion_timeout=2.0,
    )


# Test 1 - Election timeout
def test_election_timeout():
    monitor = create_monitor()

    monitor.reset_election_deadline(100.0)

    assert monitor.election_timeout_expired(100.4) is False
    assert monitor.election_timeout_expired(100.5) is True


# Test 2 - Reset election deadline
def test_reset_election_deadline():
    monitor = create_monitor()

    monitor.reset_election_deadline(100.0)
    monitor.reset_election_deadline(100.3)

    assert monitor.election_timeout_expired(100.5) is False
    assert monitor.election_timeout_expired(100.8) is True


# Test 3 - Record peer contact
def test_record_peer_contact():
    monitor = create_monitor()
    now = time.monotonic()

    monitor.record_peer_contact("n2", now)

    snapshot = monitor.snapshot(now)

    assert dict(snapshot.last_peer_contacts)["n2"] == now


# Test 4 - Record leader contact
def test_record_leader_contact():
    monitor = create_monitor()
    now = time.monotonic()

    monitor.record_leader_contact("n2", now)

    snapshot = monitor.snapshot(now)

    assert snapshot.last_leader_contact == now
    assert dict(snapshot.last_peer_contacts)["n2"] == now


# Test 5 - Detect suspected peer
def test_suspected_peer():
    monitor = create_monitor()
    now = time.monotonic()

    monitor.record_peer_contact("n2", now)
    monitor.record_peer_contact("n3", now + 1.5)

    assert monitor.suspected_peers(now + 2.0) == ("n2",)


# Test 6 - Peer recovery
def test_peer_recovery():
    monitor = create_monitor()
    now = time.monotonic()

    monitor.record_peer_contact("n2", now)

    assert "n2" in monitor.suspected_peers(now + 3.0)

    monitor.record_peer_contact("n2", now + 3.0)

    assert "n2" not in monitor.suspected_peers(now + 3.0)


# Test 7 - Snapshot
def test_snapshot():
    monitor = create_monitor()
    now = time.monotonic()

    monitor.reset_election_deadline(now)
    monitor.record_leader_contact("n2", now)

    snapshot = monitor.snapshot(now)

    assert snapshot.election_deadline == now + 0.5
    assert snapshot.last_leader_contact == now
    assert snapshot.last_peer_contacts == (("n2", now),)
    assert snapshot.suspected_peers == ()


# Test 8 - Invalid timeout configuration
def test_invalid_timeout():
    with pytest.raises(ValueError):
        ClusterFailureMonitor(
            "n1",
            ["n2", "n3"],
            election_min=0.9,
            election_max=0.5,
        )


# Test 9 - Unknown peer
def test_unknown_peer():
    monitor = create_monitor()

    with pytest.raises(ValueError):
        monitor.record_peer_contact(
            "n99", time.monotonic()
        )


# Test 10 - Contact must not reset election timer
def test_contact_does_not_reset_deadline():
    monitor = create_monitor()
    now = time.monotonic()

    monitor.reset_election_deadline(now)

    monitor.record_peer_contact("n2", now + 0.2)
    monitor.record_leader_contact("n3", now + 0.3)

    assert monitor.snapshot(now + 0.3).election_deadline == now + 0.5
    assert monitor.election_timeout_expired(now + 0.5) is True