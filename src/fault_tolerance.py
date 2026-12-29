"""Owner: Dishandanth.

FailureMonitor implementation.

Peer suspicion indicates missing direct contact
within the configured suspicion timeout.
It does not independently establish node failure.

Suspected peers remain members of the cluster
and continue to count towards the majority quorum.

Consensus retains authority over term, role
and timer-reset eligibility.
"""

import math
import random
import time
from threading import Lock

from src.contracts import FailureSnapshot


class ClusterFailureMonitor:

    def __init__(
        self,
        node_id,
        peer_ids,
        election_min=0.5,
        election_max=0.9,
        suspicion_timeout=1.8,
    ):

        # Validate timeout values
        if not all(
            math.isfinite(value) and value > 0
            for value in (
                election_min,
                election_max,
                suspicion_timeout,
            )
        ):
            raise ValueError("Timeouts must be finite and positive")

        if election_min > election_max:
            raise ValueError(
                "Election minimum cannot exceed maximum"
            )

        self.node_id = node_id

        self.peer_ids = tuple(
            peer for peer in peer_ids if peer != node_id
        )

        self.election_min = election_min
        self.election_max = election_max
        self.suspicion_timeout = suspicion_timeout

        self._lock = Lock()

        self._started_at = time.monotonic()

        self._last_peer_contacts = {}
        self._last_leader_contact = None

        self._election_deadline = (
            self._started_at
            + random.uniform(election_min, election_max)
        )

    # Function 1
    def reset_election_deadline(self, now: float) -> None:
        with self._lock:
            duration = random.uniform(
                self.election_min,
                self.election_max
            )

            self._election_deadline = now + duration

    # Function 2
    def election_timeout_expired(self, now: float) -> bool:
        with self._lock:
            return now >= self._election_deadline

    # Function 3
    def record_peer_contact(
        self, peer_id: str, now: float
    ) -> None:
        with self._lock:
            if peer_id not in self.peer_ids:
                raise ValueError("Unknown peer ID")

            self._last_peer_contacts[peer_id] = max(
                now,
                self._last_peer_contacts.get(peer_id, now)
            )

    # Function 4
    def record_leader_contact(
        self, leader_id: str, now: float
    ) -> None:
        with self._lock:
            if leader_id not in self.peer_ids:
                raise ValueError("Unknown leader ID")

            if (
                self._last_leader_contact is None
                or now > self._last_leader_contact
            ):
                self._last_leader_contact = now

            self._last_peer_contacts[leader_id] = max(
                now,
                self._last_peer_contacts.get(leader_id, now)
            )

    # Function 5 - Internal helper
    def _suspected_peers_unlocked(
        self, now: float
    ) -> tuple[str, ...]:

        suspected = []

        for peer_id in self.peer_ids:

            last_contact = self._last_peer_contacts.get(
                peer_id,
                self._started_at
            )

            elapsed = now - last_contact

            if elapsed >= self.suspicion_timeout:
                suspected.append(peer_id)

        return tuple(sorted(suspected))

    # Function 6
    def suspected_peers(
        self, now: float
    ) -> tuple[str, ...]:

        with self._lock:
            return self._suspected_peers_unlocked(now)

    # Function 7
    def snapshot(self, now: float) -> FailureSnapshot:

        with self._lock:
            return FailureSnapshot(
                election_deadline=self._election_deadline,
                last_leader_contact=self._last_leader_contact,
                last_peer_contacts=tuple(
                    sorted(self._last_peer_contacts.items())
                ),
                suspected_peers=self._suspected_peers_unlocked(now)
            )