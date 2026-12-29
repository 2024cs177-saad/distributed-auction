
import pytest

from src.contracts import TransportError
from src.fault_transport import FaultAwarePeerTransport


# Fake clock for deterministic testing

class FakeClock:

    def __init__(self):
        self.now = 100.0

    def __call__(self):
        return self.now

    def sleep(self, seconds):
        self.now += seconds


# Fake normal PeerTransport

class FakeTransport:

    def __init__(self):
        self.calls = []

    def request_vote(self, peer_id, request, *, deadline):

        self.calls.append(
            ("request_vote", peer_id, request, deadline)
        )

        return "vote_response"

    def append_entries(self, peer_id, request, *, deadline):

        self.calls.append(
            ("append_entries", peer_id, request, deadline)
        )

        return "append_response"


# Create test environment

def create_transport():

    clock = FakeClock()
    normal = FakeTransport()

    transport = FaultAwarePeerTransport(
        transport=normal,
        peer_ids=("n2", "n3"),
        clock=clock,
        sleeper=clock.sleep
    )

    return transport, normal, clock


# Test 1: Normal RequestVote communication

def test_normal_request_vote():

    transport, normal, clock = create_transport()

    response = transport.request_vote(
        "n2", "vote_request", deadline=101.0
    )

    assert response == "vote_response"
    assert len(normal.calls) == 1


# Test 2: Normal AppendEntries communication

def test_normal_append_entries():

    transport, normal, clock = create_transport()

    response = transport.append_entries(
        "n2", "heartbeat", deadline=101.0
    )

    assert response == "append_response"
    assert len(normal.calls) == 1


# Test 3: Network delay

def test_network_delay():

    transport, normal, clock = create_transport()

    transport.set_delay("n2", 0.1)

    transport.append_entries(
        "n2", "heartbeat", deadline=101.0
    )

    assert clock.now == pytest.approx(100.1)
    assert len(normal.calls) == 1


# Test 4: Complete message drop

def test_message_drop():

    transport, normal, clock = create_transport()

    transport.set_drop_rate("n2", 1.0)

    with pytest.raises(TransportError):

        transport.request_vote(
            "n2", "vote_request", deadline=101.0
        )

    assert len(normal.calls) == 0


# Test 5: Network partition

def test_network_partition():

    transport, normal, clock = create_transport()

    transport.block_peer("n2")

    with pytest.raises(TransportError):

        transport.append_entries(
            "n2", "heartbeat", deadline=101.0
        )

    assert len(normal.calls) == 0


# Test 6: Network recovery

def test_network_recovery():

    transport, normal, clock = create_transport()

    transport.block_peer("n2")

    with pytest.raises(TransportError):

        transport.append_entries(
            "n2", "heartbeat", deadline=101.0
        )

    transport.unblock_peer("n2")

    response = transport.append_entries(
        "n2", "heartbeat", deadline=101.0
    )

    assert response == "append_response"
    assert len(normal.calls) == 1


# Test 7: Delay exceeds deadline

def test_delay_exceeds_deadline():

    transport, normal, clock = create_transport()

    transport.set_delay("n2", 0.5)

    with pytest.raises(TransportError):

        transport.append_entries(
            "n2", "heartbeat", deadline=100.2
        )

    assert len(normal.calls) == 0
    assert clock.now == pytest.approx(100.2)


# Test 8: Already expired deadline

def test_expired_deadline():

    transport, normal, clock = create_transport()

    with pytest.raises(TransportError):

        transport.request_vote(
            "n2", "vote_request", deadline=99.0
        )

    assert len(normal.calls) == 0


# Test 9: Partition affects only selected peer

def test_peer_isolation():

    transport, normal, clock = create_transport()

    transport.block_peer("n2")

    response = transport.append_entries(
        "n3", "heartbeat", deadline=101.0
    )

    assert response == "append_response"
    assert len(normal.calls) == 1
    assert normal.calls[0][1] == "n3"


# Test 10: Clear all network faults

def test_clear_faults():

    transport, normal, clock = create_transport()

    transport.set_delay("n2", 0.5)
    transport.set_drop_rate("n2", 1.0)
    transport.block_peer("n2")

    transport.clear_faults()

    response = transport.append_entries(
        "n2", "heartbeat", deadline=101.0
    )

    assert response == "append_response"
    assert clock.now == 100.0
    assert len(normal.calls) == 1


# Test 11: Invalid peer ID

def test_unknown_peer():

    transport, normal, clock = create_transport()

    with pytest.raises(ValueError):

        transport.block_peer("n99")


# Test 12: Invalid delay

def test_invalid_delay():

    transport, normal, clock = create_transport()

    with pytest.raises(ValueError):

        transport.set_delay("n2", -1.0)


# Test 13: Invalid drop rate

def test_invalid_drop_rate():

    transport, normal, clock = create_transport()

    with pytest.raises(ValueError):

        transport.set_drop_rate("n2", 1.5)


# Test 14: Original deadline must be preserved

def test_deadline_preserved():

    transport, normal, clock = create_transport()

    transport.set_delay("n2", 0.1)

    transport.request_vote(
        "n2", "vote_request", deadline=100.2
    )

    assert normal.calls[0][3] == 100.2


# Test 15: Response arrives after deadline

def test_late_response():

    transport, normal, clock = create_transport()

    def slow_response(peer_id, request, *, deadline):

        clock.sleep(0.5)

        return "late_response"

    normal.append_entries = slow_response

    with pytest.raises(TransportError):

        transport.append_entries(
            "n2", "heartbeat", deadline=100.2
        )
