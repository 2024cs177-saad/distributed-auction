"""Owner: Zayyan.

gRPC adapter that receives consensus messages from other nodes. It updates the
logical clock and turns consensus errors into gRPC status codes.
"""

from collections.abc import Callable
import logging

import grpc

from proto import cluster_pb2_grpc as cluster_grpc
from src.contracts import Consensus, LogicalClock, StorageError
from src.peer_transport import CORRELATION_ID, MAX_COUNTER

logger = logging.getLogger(__name__)

# Pass these to grpc.server() when serving ClusterService.
SERVER_OPTIONS = (
    # Allow the connection checks that GrpcPeerTransport sends every second.
    ("grpc.http2.min_ping_interval_without_data_ms", 500),
    # Without this, Linux lets two processes share a port, so starting the same
    # node twice would not fail and peers would reach either one at random.
    ("grpc.so_reuseport", 0),
)


class ClusterService(cluster_grpc.ClusterServiceServicer):
    def __init__(self, consensus: Consensus, clock: LogicalClock) -> None:
        self._consensus = consensus
        self._clock = clock

    def RequestVote(self, request, context):
        return self._handle(
            "RequestVote", request.candidate_id, self._consensus.handle_request_vote, request, context
        )

    def AppendEntries(self, request, context):
        return self._handle(
            "AppendEntries", request.leader_id, self._consensus.handle_append_entries, request, context
        )

    def _handle(self, method: str, sender: str, handler: Callable, request, context):
        """Only a reply from consensus counts as an answer; every problem is an error."""
        correlation_id = dict(context.invocation_metadata()).get(CORRELATION_ID, "")
        if correlation_id:
            context.set_trailing_metadata(((CORRELATION_ID, correlation_id),))
        if request.logical_clock > MAX_COUNTER:
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, "logical_clock is out of range")

        clock = self._clock.update(request.logical_clock)
        logger.debug(
            "receive %s peer=%s term=%d clock=%d correlation_id=%s",
            method, sender, request.term, clock, correlation_id,
        )
        try:
            response = handler(request)
        except ValueError as error:
            logger.warning("rejected %s from %r: %s", method, sender, error)
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, str(error))
        except StorageError as error:
            logger.warning("could not handle %s from %r: %s", method, sender, error)
            context.abort(grpc.StatusCode.INTERNAL, f"storage failure: {error}")

        response.logical_clock = self._clock.tick()
        logger.debug(
            "send %s reply peer=%s term=%d clock=%d correlation_id=%s",
            method, sender, response.term, response.logical_clock, correlation_id,
        )
        return response
