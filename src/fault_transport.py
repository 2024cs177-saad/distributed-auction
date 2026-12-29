
"""Owner: Dishandanth.

Fault-aware PeerTransport decorator.

Supports network delay, message dropping,
directional partitions and network recovery.
"""

import logging
import math
import random
import time

from threading import Lock

from src.contracts import PeerTransport, TransportError


logger = logging.getLogger(__name__)


class FaultAwarePeerTransport:

    def __init__(
        self,
        transport: PeerTransport,
        peer_ids,
        clock=time.monotonic,
        sleeper=time.sleep
    ):
        self._transport = transport
        self._peer_ids = frozenset(peer_ids)

        self._clock = clock
        self._sleeper = sleeper

        self._lock = Lock()

        self._delays = {}
        self._drop_rates = {}
        self._blocked_peers = set()

    # Validate destination peer

    def _validate_peer(self, peer_id):

        if peer_id not in self._peer_ids:
            raise ValueError(
                f"Unknown peer ID: {peer_id}"
            )

    # Configure network delay

    def set_delay(self, peer_id, delay_seconds):

        self._validate_peer(peer_id)

        if (
            not math.isfinite(delay_seconds)
            or delay_seconds < 0
        ):
            raise ValueError(
                "Delay must be finite and non-negative"
            )

        with self._lock:
            self._delays[peer_id] = delay_seconds

        logger.info(
            "Delay configured: peer=%s delay=%s",
            peer_id,
            delay_seconds
        )

    # Configure message drop probability

    def set_drop_rate(self, peer_id, drop_rate):

        self._validate_peer(peer_id)

        if not 0 <= drop_rate <= 1:
            raise ValueError(
                "Drop rate must be between 0 and 1"
            )

        with self._lock:
            self._drop_rates[peer_id] = drop_rate

        logger.info(
            "Drop rate configured: peer=%s rate=%s",
            peer_id,
            drop_rate
        )

    # Block communication with a peer

    def block_peer(self, peer_id):

        self._validate_peer(peer_id)

        with self._lock:
            self._blocked_peers.add(peer_id)

        logger.warning(
            "Network partition: peer=%s",
            peer_id
        )

    # Restore communication with a peer

    def unblock_peer(self, peer_id):

        self._validate_peer(peer_id)

        with self._lock:
            self._blocked_peers.discard(peer_id)

        logger.info(
            "Network partition healed: peer=%s",
            peer_id
        )

    # Remove all configured network faults

    def clear_faults(self):

        with self._lock:
            self._delays.clear()
            self._drop_rates.clear()
            self._blocked_peers.clear()

        logger.info("All network faults cleared")

    # Check RPC deadline

    def _check_deadline(self, deadline):

        if self._clock() >= deadline:
            raise TransportError(
                "RPC deadline exceeded"
            )

    # Apply configured faults before sending

    def _apply_faults(self, peer_id, deadline):

        self._validate_peer(peer_id)

        self._check_deadline(deadline)

        with self._lock:

            blocked = peer_id in self._blocked_peers

            delay = self._delays.get(
                peer_id, 0.0
            )

            drop_rate = self._drop_rates.get(
                peer_id, 0.0
            )

        # Network partition

        if blocked:

            logger.warning(
                "RPC blocked: peer=%s",
                peer_id
            )

            raise TransportError(
                f"Peer {peer_id} is partitioned"
            )

        # Message drop

        if random.random() < drop_rate:

            logger.warning(
                "RPC dropped: peer=%s",
                peer_id
            )

            raise TransportError(
                f"Message dropped for {peer_id}"
            )

        # Network delay

        if delay > 0:

            remaining = deadline - self._clock()

            if remaining <= 0:
                raise TransportError(
                    "RPC deadline exceeded"
                )

            logger.info(
                "Delaying RPC: peer=%s delay=%s",
                peer_id,
                delay
            )

            self._sleeper(
                min(delay, remaining)
            )

            if delay >= remaining:
                raise TransportError(
                    "Network delay exceeded RPC deadline"
                )

        # Check deadline again after delay

        self._check_deadline(deadline)

        # Check whether a partition started during delay

        with self._lock:
            blocked = peer_id in self._blocked_peers

        if blocked:
            raise TransportError(
                f"Peer {peer_id} is partitioned"
            )

    # Forward RequestVote RPC

    def request_vote(
        self,
        peer_id,
        request,
        *,
        deadline
    ):

        self._apply_faults(peer_id, deadline)

        response = self._transport.request_vote(
            peer_id,
            request,
            deadline=deadline
        )

        self._check_deadline(deadline)

        return response

    # Forward AppendEntries RPC

    def append_entries(
        self,
        peer_id,
        request,
        *,
        deadline
    ):

        self._apply_faults(peer_id, deadline)

        response = self._transport.append_entries(
            peer_id,
            request,
            deadline=deadline
        )

        self._check_deadline(deadline)

        return response
