"""Owner: Zayyan.

Fault-free PeerTransport that sends consensus messages over gRPC. Dishandanth's
decorator wraps it to add delays, drops and partitions.
"""

from collections.abc import Callable, Mapping
import logging
import time
import uuid

import grpc

from proto import cluster_pb2 as cluster
from proto import cluster_pb2_grpc as cluster_grpc
from src.contracts import LogicalClock, TransportError

logger = logging.getLogger(__name__)

# Metadata key that links the send and receive traces of one call.
CORRELATION_ID = "correlation-id"

# Counters are uint64 on the wire, but SQLite stores signed 64-bit integers.
MAX_COUNTER = 2**63 - 1

_CHANNEL_OPTIONS = (
    # By default gRPC waits up to two minutes before it reconnects to a restarted
    # node. Try again quickly, because the node cannot vote or follow until then.
    ("grpc.initial_reconnect_backoff_ms", 100),
    ("grpc.max_reconnect_backoff_ms", 500),
    # Also the time limit for one connection attempt, and the shortest gap between two.
    ("grpc.min_reconnect_backoff_ms", 500),
    ("grpc.dns_min_time_between_resolutions_ms", 1000),  # The address may have changed.
    # Check a silent connection every second and replace it if it is dead, for
    # example after a host loses power. The ping timeout alone defaults to a minute.
    ("grpc.keepalive_time_ms", 1000),
    ("grpc.keepalive_timeout_ms", 1000),
    ("grpc.http2.ping_timeout_ms", 1000),
    # Messages between nodes must never go through a proxy set on the computer.
    ("grpc.enable_http_proxy", 0),
)


class GrpcPeerTransport:
    """Sends each message once and waits for the reply. Safe to use from many threads."""

    def __init__(
        self,
        peer_addresses: Mapping[str, str],
        *,
        clock: LogicalClock,
        now: Callable[[], float] = time.monotonic,
    ) -> None:
        """`peer_addresses` maps each peer ID to "host:port". `now` must match the deadlines."""
        self._clock = clock
        self._now = now
        self._channels = {
            peer_id: grpc.insecure_channel(address, options=_CHANNEL_OPTIONS)
            for peer_id, address in peer_addresses.items()
        }
        self._stubs = {
            peer_id: cluster_grpc.ClusterServiceStub(channel)
            for peer_id, channel in self._channels.items()
        }

    def request_vote(
        self, peer_id: str, request: cluster.RequestVoteRequest, *, deadline: float
    ) -> cluster.RequestVoteResponse:
        response = self._call(peer_id, "RequestVote", request, deadline)
        if response.vote_granted and response.term != request.term:
            raise TransportError(f"{peer_id} granted a vote for another term")
        return response

    def append_entries(
        self, peer_id: str, request: cluster.AppendEntriesRequest, *, deadline: float
    ) -> cluster.AppendEntriesResponse:
        response = self._call(peer_id, "AppendEntries", request, deadline)
        # Counting a wrong confirmation could commit an entry that is not on a majority.
        if response.success:
            confirmed = request.prev_log_index + len(request.entries)
            if response.term != request.term or not response.HasField("match_index"):
                raise TransportError(f"{peer_id} sent an incomplete confirmation")
            if response.match_index != confirmed:
                raise TransportError(f"{peer_id} did not confirm index {confirmed}")
        elif response.HasField("match_index"):
            raise TransportError(f"{peer_id} refused the entries but confirmed an index")
        return response

    def close(self) -> None:
        """Cancel running calls and close all connections."""
        for channel in self._channels.values():
            channel.close()

    def _call(self, peer_id: str, method: str, request, deadline: float):
        if peer_id not in self._stubs:
            raise ValueError(f"unknown peer: {peer_id}")
        # One request object may be shared by calls to several peers, so change a copy.
        message = type(request)()
        message.CopyFrom(request)
        correlation_id = uuid.uuid4().hex

        send = getattr(self._stubs[peer_id], method)
        self._time_left(deadline, f"before sending {method} to {peer_id}")
        message.logical_clock = self._clock.tick()
        logger.debug(
            "send %s peer=%s term=%d clock=%d correlation_id=%s",
            method, peer_id, message.term, message.logical_clock, correlation_id,
        )
        # Preparing may have been slow, so check again with nothing left to do but send.
        remaining = self._time_left(deadline, f"before sending {method} to {peer_id}")
        try:
            response = send(
                message, timeout=remaining, metadata=((CORRELATION_ID, correlation_id),)
            )
        except grpc.RpcError as error:
            raise TransportError(
                f"{method} to {peer_id} failed: {error.code().name}: {error.details()}"
            ) from error
        except ValueError as error:  # gRPC raises this once the channel is closed.
            raise TransportError(f"{method} to {peer_id} failed: {error}") from error

        # A peer always answers with its own term, after moving up to the sender's term.
        if not request.term <= response.term <= MAX_COUNTER:
            raise TransportError(f"{peer_id} answered with an invalid term: {response.term}")
        if response.logical_clock > MAX_COUNTER:
            raise TransportError(f"{peer_id} answered with an invalid logical clock")
        clock = self._clock.update(response.logical_clock)
        logger.debug(
            "receive %s reply peer=%s term=%d clock=%d correlation_id=%s",
            method, peer_id, response.term, clock, correlation_id,
        )
        # The clock counts a late reply as received, but the caller must not use it.
        self._time_left(deadline, f"before the reply to {method} from {peer_id} was ready")
        return response

    def _time_left(self, deadline: float, moment: str) -> float:
        """Seconds until the deadline. Raises TransportError once it has passed."""
        remaining = deadline - self._now()
        if remaining <= 0:
            raise TransportError(f"deadline passed {moment}")
        return remaining
