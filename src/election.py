"""Owner: Zayyan.

Raft-style consensus for one node. Voting and local status work so far;
elections, heartbeats, log replication and client proposals are still to come.
"""

from collections.abc import Callable, Sequence
import threading
import time

from proto import auction_pb2 as auction
from proto import cluster_pb2 as cluster
from src.contracts import (
    FailureMonitor,
    HardState,
    HardStateStore,
    LogicalClock,
    Replication,
    StorageError,
)

# Terms and indexes are uint64 on the wire, but SQLite stores signed 64-bit integers.
_MAX_COUNTER = 2**63 - 1


class RaftConsensus:
    """Decides this node's role and votes. One lock guards every state change."""

    def __init__(
        self,
        node_id: str,
        peer_ids: Sequence[str],
        *,
        hard_state_store: HardStateStore,
        replication: Replication,
        clock: LogicalClock,
        monitor: FailureMonitor,
        now: Callable[[], float] = time.monotonic,
    ) -> None:
        if not node_id or node_id in peer_ids or len(set(peer_ids)) != len(peer_ids):
            raise ValueError("node and peer IDs must be nonempty and unique")
        self._node_id = node_id
        self._peer_ids = frozenset(peer_ids)
        self._store = hard_state_store
        self._replication = replication
        self._clock = clock
        self._monitor = monitor
        self._now = now
        self._lock = threading.RLock()

        # A restarted node must remember its term and vote, but never its old role.
        saved = self._store.load_hard_state()
        self._term = saved.term
        self._voted_for = saved.voted_for
        self._role = auction.NODE_ROLE_FOLLOWER
        self._leader_id: str | None = None
        self._monitor.reset_election_deadline(self._now())

    def leader_id(self) -> str | None:
        with self._lock:
            return self._leader_id

    def status(self) -> auction.NodeStatus:
        with self._lock:
            progress = self._replication.progress()
            # Passing None leaves an optional protobuf field absent.
            return auction.NodeStatus(
                node_id=self._node_id,
                role=self._role,
                current_term=self._term,
                known_leader_id=self._leader_id,
                voted_for=self._voted_for,
                last_log_index=progress.last_log_index,
                last_log_term=progress.last_log_term,
                commit_index=progress.commit_index,
                last_applied=progress.last_applied,
                logical_clock=self._clock.value(),
                suspected_peers=self._monitor.suspected_peers(self._now()),
            )

    def handle_request_vote(
        self, request: cluster.RequestVoteRequest
    ) -> cluster.RequestVoteResponse:
        """Raise ValueError for a malformed request, StorageError if saving fails."""
        # 1. Bad input: reject it and change nothing.
        self._validate_vote_request(request)

        with self._lock:
            self._monitor.record_peer_contact(request.candidate_id, self._now())

            # 2. Older term: the candidate is behind.
            if request.term < self._term:
                return self._vote_response(granted=False)

            # 3. Higher term: move to it, then still decide on the vote below.
            if request.term > self._term:
                self._adopt_term(request.term)

            # 4. One vote per term. The same candidate may ask again.
            if self._voted_for not in (None, request.candidate_id):
                return self._vote_response(granted=False)

            # 5. A leader with an older log could be missing committed bids.
            if not self._candidate_log_is_current(request):
                return self._vote_response(granted=False)

            # 6. The vote must be on disk before the candidate can hear about it.
            self._save_hard_state(self._term, request.candidate_id)
            self._monitor.reset_election_deadline(self._now())
            return self._vote_response(granted=True)

    def _validate_vote_request(self, request: cluster.RequestVoteRequest) -> None:
        if request.candidate_id not in self._peer_ids:
            raise ValueError(f"candidate is not a configured peer: {request.candidate_id!r}")
        if not 1 <= request.term <= _MAX_COUNTER:
            raise ValueError("term is out of range")
        if request.last_log_index > _MAX_COUNTER:
            raise ValueError("last_log_index is out of range")
        if (request.last_log_index == 0) != (request.last_log_term == 0):
            raise ValueError("an empty log must have both last index and last term zero")
        if request.last_log_term > request.term:
            raise ValueError("last_log_term cannot be newer than the candidate's term")

    # The helpers below must be called with the lock held.

    def _candidate_log_is_current(self, request: cluster.RequestVoteRequest) -> bool:
        """Compare the last entry's term first; the index only breaks a tie."""
        own = self._replication.progress()
        return (request.last_log_term, request.last_log_index) >= (
            own.last_log_term,
            own.last_log_index,
        )

    def _adopt_term(self, term: int) -> None:
        """Move to a higher term as a follower with no vote and no known leader."""
        self._save_hard_state(term, None)
        self._role = auction.NODE_ROLE_FOLLOWER
        self._leader_id = None

    def _save_hard_state(self, term: int, voted_for: str | None) -> None:
        """Save to disk first, so memory never claims something a restart would lose."""
        try:
            self._store.save_hard_state(HardState(term, voted_for))
        except ValueError as error:
            # The request was already validated, so memory and disk must disagree.
            raise StorageError(f"saved term or vote is inconsistent: {error}") from error
        self._term = term
        self._voted_for = voted_for

    def _vote_response(self, *, granted: bool) -> cluster.RequestVoteResponse:
        # The gRPC adapter adds the logical clock when it sends the reply.
        return cluster.RequestVoteResponse(term=self._term, vote_granted=granted)
