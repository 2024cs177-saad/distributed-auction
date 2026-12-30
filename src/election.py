"""Owner: Zayyan.

Raft-style consensus for one node. Voting, elections, heartbeats and the
follower side of log replication work so far; the leader does not send log
entries or accept client proposals yet.
"""

from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from functools import partial
import logging
import math
import threading
import time

from proto import auction_pb2 as auction
from proto import cluster_pb2 as cluster
from src.contracts import (
    FailureMonitor,
    HardState,
    HardStateStore,
    LogicalClock,
    PeerTransport,
    Replication,
    StorageError,
    TransportError,
)

logger = logging.getLogger(__name__)

# Terms and indexes are uint64 on the wire, but SQLite stores signed 64-bit integers.
_MAX_COUNTER = 2**63 - 1

# How many entries to read at a time when checking the whole log.
_LOG_CHECK_BATCH = 200

# Seconds to wait before trying again to apply an entry that could not be applied.
_APPLY_RETRY_DELAY = 1.0

Task = Callable[[], None]


def _start_thread(task: Task) -> None:
    threading.Thread(target=task, daemon=True).start()


class RaftConsensus:
    """Decides this node's role and votes. One lock guards every state change.

    Peer calls and applying entries run through `run_in_background`, never while the
    lock is held, so a slow or dead peer or many new bids cannot block the timer loop
    or incoming requests.
    """

    def __init__(
        self,
        node_id: str,
        peer_ids: Sequence[str],
        *,
        hard_state_store: HardStateStore,
        replication: Replication,
        clock: LogicalClock,
        monitor: FailureMonitor,
        transport: PeerTransport,
        heartbeat_interval: float = 0.1,
        rpc_deadline: float = 0.2,
        now: Callable[[], float] = time.monotonic,
        run_in_background: Callable[[Task], None] = _start_thread,
    ) -> None:
        node_ids = [node_id, *peer_ids]
        if not all(node_ids) or len(set(node_ids)) != len(node_ids):
            raise ValueError("node and peer IDs must be nonempty and unique")
        for seconds in (heartbeat_interval, rpc_deadline):
            if not math.isfinite(seconds) or seconds <= 0:
                raise ValueError("heartbeat_interval and rpc_deadline must be positive and finite")
        self._node_id = node_id
        self._peer_ids = tuple(peer_ids)
        # Counts every configured node, including ones that are down.
        self._majority = (len(self._peer_ids) + 1) // 2 + 1
        self._store = hard_state_store
        self._replication = replication
        self._clock = clock
        self._monitor = monitor
        self._transport = transport
        self._heartbeat_interval = heartbeat_interval
        self._rpc_deadline = rpc_deadline
        self._now = now
        self._run_in_background = run_in_background
        self._lock = threading.RLock()

        # A restarted node must remember its term and vote, but never its old role.
        saved = self._store.load_hard_state()
        self._term = saved.term
        self._voted_for = saved.voted_for
        self._role = auction.NODE_ROLE_FOLLOWER
        self._leader_id: str | None = None
        # While either of these is set, the node takes no part in consensus.
        self._unsaved_term: int | None = None  # A term that could not be saved.
        self._log_failed = False  # The log gave an error and was not checked since.
        self._votes: set[str] = set()  # Who voted for this node in this term.
        # Leader only: the next entry to send, and the last entry known to be copied.
        self._next_index: dict[str, int] = {}
        self._match_index: dict[str, int] = {}
        self._next_heartbeat = -math.inf
        self._applying = False  # Only one worker may apply entries at a time.
        self._next_apply = -math.inf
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

    def on_timer(self, now: float) -> None:
        """Call this often. Raises StorageError if local state cannot be saved or read."""
        with self._lock:
            self._require_working_storage()
            if self._role == auction.NODE_ROLE_LEADER:
                if now < self._next_heartbeat:
                    return
                self._next_heartbeat = now + self._heartbeat_interval
                send = self._send_heartbeat
                with self._log_errors_stop_node():
                    requests = {peer: self._heartbeat_for(peer) for peer in self._peer_ids}
            elif self._monitor.election_timeout_expired(now):
                send = self._ask_for_vote
                requests = dict.fromkeys(self._peer_ids, self._start_election(now))
            else:
                return
        for peer_id, request in requests.items():
            self._run_in_background(partial(send, peer_id, request))

    def handle_request_vote(
        self, request: cluster.RequestVoteRequest
    ) -> cluster.RequestVoteResponse:
        """Raise ValueError for a malformed request, StorageError if saving fails."""
        # 1. Bad input: reject it and change nothing.
        self._validate_vote_request(request)

        with self._lock:
            self._require_working_storage(request.term)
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

    def handle_append_entries(
        self, request: cluster.AppendEntriesRequest
    ) -> cluster.AppendEntriesResponse:
        """Raise ValueError for a malformed request, StorageError if saving fails."""
        # 1. Bad input: reject it and change nothing.
        self._validate_append_request(request)

        with self._lock:
            self._require_working_storage(request.term)
            # A term has only one leader, so a second one is bad input too.
            if request.term == self._term and self._leader_id not in (None, request.leader_id):
                raise ValueError(f"term {request.term} already has leader {self._leader_id}")
            now = self._now()
            self._monitor.record_peer_contact(request.leader_id, now)

            # 2. Older term: tell the old leader that it has been replaced.
            if request.term < self._term:
                return cluster.AppendEntriesResponse(term=self._term, success=False)

            # 3. Accept the leader. This counts even if the logs differ below.
            if request.term > self._term:
                self._adopt_term(request.term)
            self._role = auction.NODE_ROLE_FOLLOWER
            self._leader_id = request.leader_id
            self._monitor.record_leader_contact(request.leader_id, now)
            self._monitor.reset_election_deadline(now)

            with self._log_errors_stop_node():
                # 4. Entries may only be added after a matching earlier entry.
                merged = self._replication.merge_entries(
                    request.prev_log_index, request.prev_log_term, request.entries
                )
                if not merged.matched:
                    return cluster.AppendEntriesResponse(term=self._term, success=False)

                # 5. Entries past the matched index are not confirmed by this leader.
                progress = self._replication.progress()
                commit_index = min(request.leader_commit, merged.match_index)
                if commit_index > progress.commit_index:
                    self._replication.advance_commit(commit_index)

            # 6. Success: the leader learns how much of its log is stored here. That
            # does not depend on applying, which is slow and happens in the background.
            response = cluster.AppendEntriesResponse(
                term=self._term, success=True, match_index=merged.match_index
            )
            start_worker = (
                max(commit_index, progress.commit_index) > progress.last_applied
                and self._reserve_applying()
            )
        if start_worker:
            self._start_applying()
        return response

    def _validate_append_request(self, request: cluster.AppendEntriesRequest) -> None:
        if request.leader_id not in self._peer_ids:
            raise ValueError(f"leader is not a configured peer: {request.leader_id!r}")
        if not 1 <= request.term <= _MAX_COUNTER:
            raise ValueError("term is out of range")
        if request.leader_commit > _MAX_COUNTER:
            raise ValueError("leader_commit is out of range")
        if request.prev_log_index + len(request.entries) > _MAX_COUNTER:
            raise ValueError("log index is out of range")
        if (request.prev_log_index == 0) != (request.prev_log_term == 0):
            raise ValueError("previous index and term must both be zero or both be set")

        index, term = request.prev_log_index, request.prev_log_term
        for entry in request.entries:
            index += 1
            if entry.log_index != index:
                raise ValueError(f"expected log index {index}, got {entry.log_index}")
            if entry.term < max(term, 1):
                raise ValueError(f"term of entry {index} is zero or goes back")
            if entry.logical_clock > _MAX_COUNTER:
                raise ValueError(f"logical clock of entry {index} is out of range")
            command = entry.WhichOneof("command")
            if command is None or (
                command != "no_op" and not getattr(entry, command).ListFields()
            ):
                raise ValueError(f"entry {index} has no command")
            # A NoOp has no fields, so any content is unknown data. Storage refuses
            # it too, but only after the term, leader and timer have changed.
            if command == "no_op" and entry.no_op.ByteSize() > 0:
                raise ValueError(f"the no-op at index {index} is not empty")
            term = entry.term
        if term > request.term:
            raise ValueError("log entries cannot be newer than the leader's term")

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

    def _ask_for_vote(self, peer_id: str, request: cluster.RequestVoteRequest) -> None:
        """Runs in the background, so problems are logged instead of raised."""
        if not self._is_still(auction.NODE_ROLE_CANDIDATE, request.term):
            return
        try:
            response = self._transport.request_vote(
                peer_id, request, deadline=self._now() + self._rpc_deadline
            )
            self._handle_vote_response(peer_id, request, response)
        except TransportError as error:
            logger.debug("no vote reply from %s: %s", peer_id, error)
        except StorageError:
            logger.exception("could not save state after a vote reply from %s", peer_id)

    def _handle_vote_response(
        self,
        peer_id: str,
        request: cluster.RequestVoteRequest,
        response: cluster.RequestVoteResponse,
    ) -> None:
        with self._lock:
            self._monitor.record_peer_contact(peer_id, self._now())
            self._require_working_storage(response.term)
            if response.term > self._term:
                self._adopt_term(response.term)
                return
            # The lock was free during the call, so this election may be over.
            if self._role != auction.NODE_ROLE_CANDIDATE or self._term != request.term:
                return
            if not response.vote_granted or response.term != request.term:
                return
            self._votes.add(peer_id)
            if len(self._votes) < self._majority:
                return
            self._become_leader()
        # Announce the new leader now, before another node's timer runs out.
        self.on_timer(self._now())

    def _send_heartbeat(self, peer_id: str, request: cluster.AppendEntriesRequest) -> None:
        """Runs in the background, so problems are logged instead of raised."""
        if not self._is_still(auction.NODE_ROLE_LEADER, request.term):
            return
        try:
            response = self._transport.append_entries(
                peer_id, request, deadline=self._now() + self._rpc_deadline
            )
            with self._lock:
                self._monitor.record_peer_contact(peer_id, self._now())
                self._require_working_storage(response.term)
                if response.term > self._term:
                    self._adopt_term(response.term)
        except TransportError as error:
            logger.debug("no heartbeat reply from %s: %s", peer_id, error)
        except StorageError:
            logger.exception("could not save state after a heartbeat reply from %s", peer_id)

    def _start_applying(self) -> None:
        """Call this without the lock, after _reserve_applying() returned True."""
        try:
            self._run_in_background(self._apply_committed_entries)
        except RuntimeError:  # The computer has no thread left; the next message retries.
            logger.exception("%s could not start applying entries", self._node_id)
            with self._lock:
                self._applying = False

    def _apply_committed_entries(self) -> None:
        """Runs in the background until every committed entry is applied.

        Committed entries never change, so applying them needs no lock. Votes and
        heartbeats continue meanwhile, and may commit more entries for the next round.
        """
        try:
            while True:
                with self._lock:
                    progress = self._replication.progress()
                    if progress.last_applied >= progress.commit_index:
                        # Still under the lock, so a new commit cannot be overlooked.
                        self._applying = False
                        return
                self._replication.apply_committed(progress.commit_index)
        except Exception as error:  # The state machine may raise anything.
            logger.exception("%s could not apply its committed entries", self._node_id)
            with self._lock:
                self._applying = False
                self._next_apply = self._now() + _APPLY_RETRY_DELAY
                self._stop_after_log_error(error)

    def _is_still(self, role: auction.NodeRole.ValueType, term: int) -> bool:
        """Check just before sending, as things may change after a call is scheduled."""
        with self._lock:
            return self._role == role and self._term == term

    # The helpers below must be called with the lock held.

    def _start_election(self, now: float) -> cluster.RequestVoteRequest:
        """Move to the next term, vote for this node and build the vote request."""
        with self._log_errors_stop_node():
            progress = self._replication.progress()
        self._save_hard_state(self._term + 1, self._node_id)
        self._role = auction.NODE_ROLE_CANDIDATE
        self._leader_id = None
        self._votes = {self._node_id}
        self._monitor.reset_election_deadline(now)
        logger.info("%s started an election for term %d", self._node_id, self._term)
        request = cluster.RequestVoteRequest(
            term=self._term,
            candidate_id=self._node_id,
            last_log_index=progress.last_log_index,
            last_log_term=progress.last_log_term,
        )
        if len(self._votes) >= self._majority:  # Only in a one-node cluster.
            self._become_leader()
        return request

    def _become_leader(self) -> None:
        """Take over and add a no-op, which lets this term commit older entries."""
        # Append first: a node that cannot write its log must not lead.
        with self._log_errors_stop_node():
            last_index = self._replication.progress().last_log_index
            self._replication.append_local(
                cluster.LogEntry(
                    log_index=last_index + 1,
                    term=self._term,
                    logical_clock=self._clock.tick(),
                    no_op=cluster.NoOp(),
                )
            )
        self._role = auction.NODE_ROLE_LEADER
        self._leader_id = self._node_id
        self._next_index = {peer_id: last_index + 1 for peer_id in self._peer_ids}
        self._match_index = {peer_id: 0 for peer_id in self._peer_ids}
        self._next_heartbeat = -math.inf  # The first heartbeat is due immediately.
        logger.info("%s became leader for term %d", self._node_id, self._term)

    def _candidate_log_is_current(self, request: cluster.RequestVoteRequest) -> bool:
        """Compare the last entry's term first; the index only breaks a tie."""
        with self._log_errors_stop_node():
            own = self._replication.progress()
        return (request.last_log_term, request.last_log_index) >= (
            own.last_log_term,
            own.last_log_index,
        )

    def _heartbeat_for(self, peer_id: str) -> cluster.AppendEntriesRequest:
        prev_index = self._next_index[peer_id] - 1
        prev_term = self._replication.term_at(prev_index)
        if prev_term is None:
            raise StorageError(f"log entry {prev_index} is missing")
        return cluster.AppendEntriesRequest(
            term=self._term,
            leader_id=self._node_id,
            prev_log_index=prev_index,
            prev_log_term=prev_term,
            leader_commit=self._replication.progress().commit_index,
        )

    def _reserve_applying(self) -> bool:
        """True if the caller must start the worker once it has released the lock."""
        if self._applying or self._now() < self._next_apply:
            return False
        self._applying = True
        return True

    def _adopt_term(self, term: int) -> None:
        """Move to a higher term as a follower with no vote and no known leader."""
        self._save_hard_state(term, None)
        self._step_down()

    def _step_down(self) -> None:
        self._role = auction.NODE_ROLE_FOLLOWER
        self._leader_id = None
        self._votes = set()

    def _save_hard_state(self, term: int, voted_for: str | None) -> None:
        """Save to disk first, so memory never claims something a restart would lose."""
        try:
            self._store.save_hard_state(HardState(term, voted_for))
        except (StorageError, ValueError) as error:
            # Without a working disk this node must not lead, vote or start elections.
            self._step_down()
            if self._unsaved_term is None:  # Log once, not on every retry.
                logger.error("%s stopped: cannot save term %d: %s", self._node_id, term, error)
            self._unsaved_term = max(term, self._unsaved_term or 0)
            if isinstance(error, StorageError):
                raise
            # The values were already validated, so memory and disk must disagree.
            raise StorageError(f"saved term or vote is inconsistent: {error}") from error
        self._term = term
        self._voted_for = voted_for
        self._unsaved_term = None

    def _require_working_storage(self, seen_term: int = 0) -> None:
        """After a storage failure, check again. Raises StorageError while it lasts.

        Call this before acting on any message, with the term it carries. A higher
        term is kept even while the node is stopped. Otherwise the node could forget
        it and take part in an older term after the storage works again.
        """
        if self._unsaved_term is not None:
            self._retry_save(seen_term)
        if self._log_failed:
            # The term is stored apart from the log, so save it before the check fails.
            if seen_term > self._term:
                self._adopt_term(seen_term)
            self._check_whole_log()

    def _retry_save(self, seen_term: int) -> None:
        self._unsaved_term = max(self._unsaved_term, seen_term)
        # The failed save may still have reached the disk, so trust the disk, not memory.
        saved = self._store.load_hard_state()
        term = max(saved.term, self._unsaved_term)
        self._save_hard_state(term, saved.voted_for if saved.term == term else None)
        logger.info("%s can save again and is a follower in term %d", self._node_id, term)

    @contextmanager
    def _log_errors_stop_node(self) -> Iterator[None]:
        """Wrap every use of the log that a decision depends on.

        The error may mean that an entry is missing. Without this, the next heartbeat
        could match a later entry and confirm a log that is known to be incomplete.
        """
        try:
            yield
        except StorageError as error:
            self._stop_after_log_error(error)
            raise

    def _stop_after_log_error(self, error: Exception) -> None:
        self._step_down()
        if not self._log_failed:  # Log once, not on every retry.
            logger.error("%s stopped: its log failed: %s", self._node_id, error)
        self._log_failed = True

    def _check_whole_log(self) -> None:
        """Continue only if every entry can be read, in order and without a gap."""
        last_index = self._replication.progress().last_log_index
        index = 1
        while index <= last_index:
            entries = self._replication.entries_from(index, limit=_LOG_CHECK_BATCH)
            if not entries:
                raise StorageError(f"log entry {index} is missing")
            for entry in entries:
                if entry.log_index != index:
                    raise StorageError(f"log entry {index} is missing")
                index += 1
        self._log_failed = False
        logger.info("%s can read its whole log again", self._node_id)

    def _vote_response(self, *, granted: bool) -> cluster.RequestVoteResponse:
        # The gRPC adapter adds the logical clock when it sends the reply.
        return cluster.RequestVoteResponse(term=self._term, vote_granted=granted)
