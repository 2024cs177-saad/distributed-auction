"""GrpcPeerTransport and ClusterService over real local connections."""

from concurrent.futures import ThreadPoolExecutor
import socket
import threading
import time

import grpc
import pytest

from proto import cluster_pb2 as cluster
from proto import cluster_pb2_grpc as cluster_grpc
from src.cluster_service import ClusterService
from src.contracts import StorageError, TransportError
from src.peer_transport import CORRELATION_ID, GrpcPeerTransport
from tests.unit.fakes import FakeLogicalClock
from tests.unit.grpc_cluster import start_server

VOTE = cluster.RequestVoteRequest(term=3, candidate_id="n1", last_log_index=2, last_log_term=1)
APPEND = cluster.AppendEntriesRequest(
    term=3, leader_id="n1", prev_log_index=2, prev_log_term=1, leader_commit=2,
    entries=[cluster.LogEntry(log_index=3, term=3, logical_clock=9, no_op=cluster.NoOp())],
)


class ScriptedPeer(cluster_grpc.ClusterServiceServicer):
    """Answers with whatever a test chooses and remembers what it received."""

    def __init__(self) -> None:
        self.reply = None
        self.error: tuple[grpc.StatusCode, str] | None = None
        self.release = threading.Event()
        self.release.set()
        self.received = []
        self.correlation_ids: list[str] = []

    def RequestVote(self, request, context):
        self.received.append(request)
        self.correlation_ids.append(dict(context.invocation_metadata())[CORRELATION_ID])
        self.release.wait(timeout=5)
        if self.error:
            context.abort(*self.error)
        return self.reply

    AppendEntries = RequestVote


class ScriptedConsensus:
    """Stands in for consensus behind a real ClusterService."""

    def __init__(self) -> None:
        self.outcome = None
        self.received = []

    def handle_request_vote(self, request):
        self.received.append(request)
        if isinstance(self.outcome, Exception):
            raise self.outcome
        return self.outcome

    handle_append_entries = handle_request_vote


@pytest.fixture
def connect():
    """Start a server for a servicer and return a transport whose only peer is n2."""
    servers, transports = [], []

    def start(servicer, clock=None) -> GrpcPeerTransport:
        server, address = start_server(servicer)
        servers.append(server)
        transports.append(GrpcPeerTransport({"n2": address}, clock=clock or FakeLogicalClock()))
        return transports[-1]

    yield start
    for transport in transports:
        transport.close()
    for server in servers:
        server.stop(0).wait(timeout=5)


def soon(seconds: float = 5.0) -> float:
    return time.monotonic() + seconds


# Sending.


def test_vote_and_append_reach_consensus_and_return_its_answer(connect) -> None:
    consensus = ScriptedConsensus()
    transport = connect(ClusterService(consensus, FakeLogicalClock()))

    consensus.outcome = cluster.RequestVoteResponse(term=3, vote_granted=True)
    response = transport.request_vote("n2", VOTE, deadline=soon())
    assert (response.term, response.vote_granted) == (3, True)

    consensus.outcome = cluster.AppendEntriesResponse(term=3, success=True, match_index=3)
    response = transport.append_entries("n2", APPEND, deadline=soon())
    assert (response.term, response.success, response.match_index) == (3, True, 3)

    vote, append = consensus.received
    for received, sent in ((vote, VOTE), (append, APPEND)):
        assert received.logical_clock > 0
        received.logical_clock = 0  # The only field that sending may change.
        assert received == sent


def test_refusals_are_answers_not_errors(connect) -> None:
    peer = ScriptedPeer()
    transport = connect(peer)
    peer.reply = cluster.RequestVoteResponse(term=8)
    assert not transport.request_vote("n2", VOTE, deadline=soon()).vote_granted
    peer.reply = cluster.AppendEntriesResponse(term=8)
    assert transport.append_entries("n2", APPEND, deadline=soon()).term == 8


def test_empty_heartbeat_can_confirm_index_zero(connect) -> None:
    peer = ScriptedPeer()
    peer.reply = cluster.AppendEntriesResponse(term=1, success=True, match_index=0)
    request = cluster.AppendEntriesRequest(term=1, leader_id="n1")
    response = connect(peer).append_entries("n2", request, deadline=soon())
    assert response.success and response.HasField("match_index")


def test_clocks_follow_the_message_there_and_back(connect) -> None:
    consensus = ScriptedConsensus()
    consensus.outcome = cluster.RequestVoteResponse(term=3)
    sender, receiver = FakeLogicalClock(), FakeLogicalClock()
    receiver.update(100)  # Now 101.
    transport = connect(ClusterService(consensus, receiver), sender)
    response = transport.request_vote("n2", VOTE, deadline=soon())
    assert consensus.received[0].logical_clock == 1  # Sender: tick to 1.
    assert response.logical_clock == 103  # Receiver: update to 102, tick to 103.
    assert receiver.value() == 103
    assert sender.value() == 104


def test_shared_request_is_not_changed_and_each_call_has_its_own_id_and_clock(connect) -> None:
    peer = ScriptedPeer()
    peer.reply = cluster.RequestVoteResponse(term=3)
    transport = connect(peer)
    before = VOTE.SerializeToString()
    with ThreadPoolExecutor(max_workers=8) as pool:
        list(pool.map(lambda _: transport.request_vote("n2", VOTE, deadline=soon()), range(40)))
    assert VOTE.SerializeToString() == before
    assert len({request.logical_clock for request in peer.received}) == 40
    assert len(set(peer.correlation_ids)) == 40


def test_service_returns_the_correlation_id() -> None:
    consensus = ScriptedConsensus()
    consensus.outcome = cluster.RequestVoteResponse(term=3)
    server, address = start_server(ClusterService(consensus, FakeLogicalClock()))
    try:
        with grpc.insecure_channel(address) as channel:
            stub = cluster_grpc.ClusterServiceStub(channel)
            _, call = stub.RequestVote.with_call(
                VOTE, timeout=5, metadata=((CORRELATION_ID, "abc"),)
            )
            assert dict(call.trailing_metadata())[CORRELATION_ID] == "abc"
            stub.RequestVote(VOTE, timeout=5)  # The ID is for tracing only, so it is optional.
    finally:
        server.stop(0).wait(timeout=5)


# Problems reported by the peer.


@pytest.mark.parametrize(
    ("problem", "code"),
    [
        (ValueError("bad term"), grpc.StatusCode.INVALID_ARGUMENT),
        (StorageError("disk"), grpc.StatusCode.INTERNAL),
        (RuntimeError("bug"), grpc.StatusCode.UNKNOWN),
    ],
)
def test_consensus_problems_become_errors_never_answers(connect, problem, code) -> None:
    consensus = ScriptedConsensus()
    consensus.outcome = problem
    transport = connect(ClusterService(consensus, FakeLogicalClock()))
    for send, request in ((transport.request_vote, VOTE), (transport.append_entries, APPEND)):
        with pytest.raises(TransportError) as caught:
            send("n2", request, deadline=soon())
        assert caught.value.__cause__.code() == code


def test_impossible_clock_is_rejected_before_it_can_spread(connect) -> None:
    consensus, receiver = ScriptedConsensus(), FakeLogicalClock()
    sender = FakeLogicalClock()
    sender.update(2**63 - 1)
    transport = connect(ClusterService(consensus, receiver), sender)
    with pytest.raises(TransportError, match="INVALID_ARGUMENT"):
        transport.request_vote("n2", VOTE, deadline=soon())
    assert consensus.received == []
    assert receiver.value() == 0


@pytest.mark.parametrize(
    "reply",
    [
        cluster.RequestVoteResponse(term=0),
        cluster.RequestVoteResponse(term=2),  # Older than the request.
        cluster.RequestVoteResponse(term=2**63),
        cluster.RequestVoteResponse(term=4, vote_granted=True),
        cluster.RequestVoteResponse(term=3, vote_granted=True, logical_clock=2**63),
    ],
)
def test_impossible_vote_replies_are_errors(connect, reply) -> None:
    peer, clock = ScriptedPeer(), FakeLogicalClock()
    peer.reply = reply
    with pytest.raises(TransportError):
        connect(peer, clock).request_vote("n2", VOTE, deadline=soon())
    assert clock.value() < 2**62


@pytest.mark.parametrize(
    "reply",
    [
        cluster.AppendEntriesResponse(term=3, success=True),  # Confirms nothing.
        cluster.AppendEntriesResponse(term=3, success=True, match_index=2),
        cluster.AppendEntriesResponse(term=3, success=True, match_index=4),
        cluster.AppendEntriesResponse(term=4, success=True, match_index=3),
        cluster.AppendEntriesResponse(term=3, success=False, match_index=3),
    ],
)
def test_impossible_append_replies_are_errors(connect, reply) -> None:
    peer = ScriptedPeer()
    peer.reply = reply
    with pytest.raises(TransportError):
        connect(peer).append_entries("n2", APPEND, deadline=soon())


def test_confirmation_must_name_its_index_even_when_it_is_zero(connect) -> None:
    peer = ScriptedPeer()
    peer.reply = cluster.AppendEntriesResponse(term=1, success=True)  # match_index is missing.
    request = cluster.AppendEntriesRequest(term=1, leader_id="n1")
    with pytest.raises(TransportError):
        connect(peer).append_entries("n2", request, deadline=soon())


# Deadlines and broken connections.


def test_unknown_peer_is_a_caller_error(connect) -> None:
    with pytest.raises(ValueError):
        connect(ScriptedPeer()).request_vote("n9", VOTE, deadline=soon())


def test_passed_deadline_sends_nothing(connect) -> None:
    peer, clock = ScriptedPeer(), FakeLogicalClock()
    with pytest.raises(TransportError):
        connect(peer, clock).request_vote("n2", VOTE, deadline=time.monotonic())
    assert peer.received == []
    assert clock.value() == 0


class SlowClock(FakeLogicalClock):
    """Takes longer than the deadline of the tests below, before or after the call."""

    def __init__(self, slow_step: str) -> None:
        super().__init__()
        self._slow_step = slow_step

    def tick(self) -> int:
        if self._slow_step == "tick":
            time.sleep(0.4)
        return super().tick()

    def update(self, remote_clock: int) -> int:
        if self._slow_step == "update":
            time.sleep(0.4)
        return super().update(remote_clock)


@pytest.mark.parametrize("method", ["request_vote", "append_entries"])
def test_slow_preparation_does_not_send_after_the_deadline(connect, method) -> None:
    peer = ScriptedPeer()
    transport = connect(peer, SlowClock("tick"))
    request = VOTE if method == "request_vote" else APPEND
    with pytest.raises(TransportError, match="before sending"):
        getattr(transport, method)("n2", request, deadline=soon(0.3))
    time.sleep(0.1)  # A message that was sent anyway would arrive by now.
    assert peer.received == []


def test_reply_after_the_deadline_is_not_used_but_moves_the_clock(connect) -> None:
    peer, clock = ScriptedPeer(), SlowClock("update")
    peer.reply = cluster.RequestVoteResponse(term=3, vote_granted=True, logical_clock=50)
    with pytest.raises(TransportError, match="deadline passed before the reply"):
        connect(peer, clock).request_vote("n2", VOTE, deadline=soon(0.3))
    assert len(peer.received) == 1
    assert clock.value() == 51


def test_silent_peer_is_given_up_at_the_deadline(connect) -> None:
    peer = ScriptedPeer()
    peer.reply = cluster.RequestVoteResponse(term=3)
    transport = connect(peer)
    transport.request_vote("n2", VOTE, deadline=soon())
    peer.release.clear()
    start = time.monotonic()
    try:
        with pytest.raises(TransportError, match="DEADLINE_EXCEEDED"):
            transport.request_vote("n2", VOTE, deadline=start + 0.2)
        assert 0.15 < time.monotonic() - start < 1.5
    finally:
        peer.release.set()


def test_stopped_server_fails_before_the_deadline_has_long_passed() -> None:
    server, address = start_server(ScriptedPeer())
    server.stop(0).wait(timeout=5)
    transport = GrpcPeerTransport({"n2": address}, clock=FakeLogicalClock())
    try:
        start = time.monotonic()
        with pytest.raises(TransportError):
            transport.request_vote("n2", VOTE, deadline=start + 0.3)
        assert time.monotonic() - start < 1.5
    finally:
        transport.close()


def test_closing_ends_running_calls_and_refuses_new_ones(connect) -> None:
    peer = ScriptedPeer()
    peer.release.clear()
    transport = connect(peer)
    errors = []

    def send() -> None:
        try:
            transport.request_vote("n2", VOTE, deadline=soon(4))
        except TransportError as error:
            errors.append(error)

    thread = threading.Thread(target=send)
    thread.start()
    limit = soon()
    while not peer.received and time.monotonic() < limit:
        time.sleep(0.005)
    start = time.monotonic()
    transport.close()
    thread.join(timeout=5)
    peer.release.set()
    assert len(errors) == 1
    assert time.monotonic() - start < 2
    with pytest.raises(TransportError):
        transport.request_vote("n2", VOTE, deadline=soon())


def wait_until_reached(transport: GrpcPeerTransport, limit: float) -> float:
    """Send every 100 ms, like a leader, and return how long it took to get through."""
    start = time.monotonic()
    while time.monotonic() - start < limit:
        try:
            transport.request_vote("n2", VOTE, deadline=time.monotonic() + 0.2)
            return time.monotonic() - start
        except TransportError:
            time.sleep(0.1)
    raise AssertionError(f"the peer was not reached within {limit} seconds")


def test_restarted_peer_is_reached_quickly() -> None:
    peer = ScriptedPeer()
    peer.reply = cluster.RequestVoteResponse(term=3)
    server, address = start_server(peer)
    transport = GrpcPeerTransport({"n2": address}, clock=FakeLogicalClock())
    try:
        wait_until_reached(transport, limit=5)
        server.stop(0).wait(timeout=5)
        with pytest.raises(AssertionError):
            wait_until_reached(transport, limit=1)
        server, _ = start_server(peer, address)
        assert wait_until_reached(transport, limit=5) < 1.5
    finally:
        transport.close()
        server.stop(0).wait(timeout=5)


def test_connection_attempts_do_not_become_rare_during_a_long_outage() -> None:
    """gRPC doubles its waiting time by default, up to two minutes."""
    attempts = []
    listener = socket.create_server(("127.0.0.1", 0))

    def refuse() -> None:
        while True:
            try:
                connection, _ = listener.accept()
            except OSError:
                return
            attempts.append(time.monotonic())
            connection.close()

    threading.Thread(target=refuse, daemon=True).start()
    transport = GrpcPeerTransport(
        {"n2": f"127.0.0.1:{listener.getsockname()[1]}"}, clock=FakeLogicalClock()
    )
    start = time.monotonic()
    try:
        with pytest.raises(AssertionError):
            wait_until_reached(transport, limit=6)
    finally:
        transport.close()
        listener.close()
    assert len([attempt for attempt in attempts if attempt > start + 3]) >= 4


class FreezableProxy:
    """Forwards TCP connections. freeze() makes the open ones silent without closing them."""

    def __init__(self, target: str) -> None:
        host, port = target.split(":")
        self._target = (host, int(port))
        self._frozen: threading.Event = threading.Event()
        self._sockets: list[socket.socket] = []
        self._listener = socket.create_server(("127.0.0.1", 0))
        self.address = f"127.0.0.1:{self._listener.getsockname()[1]}"
        threading.Thread(target=self._accept, daemon=True).start()

    def _accept(self) -> None:
        while True:
            try:
                client, _ = self._listener.accept()
            except OSError:
                return
            server = socket.create_connection(self._target)
            self._sockets += [client, server]
            for source, target in ((client, server), (server, client)):
                threading.Thread(
                    target=self._copy, args=(source, target, self._frozen), daemon=True
                ).start()

    @staticmethod
    def _copy(source: socket.socket, target: socket.socket, frozen: threading.Event) -> None:
        try:
            while data := source.recv(65536):
                if not frozen.is_set():
                    target.sendall(data)
        except OSError:
            pass

    def freeze(self) -> None:
        self._frozen.set()
        self._frozen = threading.Event()  # New connections work.

    def close(self) -> None:
        for each in [self._listener, *self._sockets]:
            each.close()


def test_silently_dead_connection_is_replaced() -> None:
    peer = ScriptedPeer()
    peer.reply = cluster.RequestVoteResponse(term=3)
    server, address = start_server(peer)
    proxy = FreezableProxy(address)
    transport = GrpcPeerTransport({"n2": proxy.address}, clock=FakeLogicalClock())
    try:
        wait_until_reached(transport, limit=5)
        proxy.freeze()
        with pytest.raises(TransportError):
            transport.request_vote("n2", VOTE, deadline=soon(0.2))
        assert wait_until_reached(transport, limit=10) < 6
    finally:
        transport.close()
        proxy.close()
        server.stop(0).wait(timeout=5)


def test_proxy_settings_of_the_computer_are_ignored(connect, monkeypatch) -> None:
    for name in ("http_proxy", "grpc_proxy", "https_proxy"):
        monkeypatch.setenv(name, "http://127.0.0.1:9")  # Nothing listens there.
    monkeypatch.delenv("no_proxy", raising=False)
    monkeypatch.delenv("no_grpc_proxy", raising=False)
    peer = ScriptedPeer()
    peer.reply = cluster.RequestVoteResponse(term=3)
    connect(peer).request_vote("n2", VOTE, deadline=soon())
