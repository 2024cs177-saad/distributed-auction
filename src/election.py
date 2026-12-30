"""Owner: Zayyan.

Raft-style consensus for one node: voting, elections, heartbeats, copying the
log, committing, client commands and safe reads.
"""

from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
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
    Mutation,
    PeerTransport,
    ReadBarrierResult,
    Replication,
    StorageError,
    TransportError,
)

logger = logging.getLogger(__name__)

# Terms and indexes are uint64 on the wire, but SQLite stores signed 64-bit integers.
_MAX_COUNTER = 2**63 - 1

# How many entries to read at a time when checking the whole log.
_LOG_CHECK_BATCH = 200

# Limits for one message, so that it fits in the RPC deadline and in gRPC's 4 MB limit.
_MAX_BATCH_ENTRIES = 100
_MAX_BATCH_BYTES = 1_000_000

# Seconds to wait before trying again to apply an entry that could not be applied.
_APPLY_RETRY_DELAY = 1.0

# With more unapplied entries than this, new ones must wait. Applying is slow, and saving
# many entries at the same time would delay heartbeats until the leader is replaced.
_MAX_UNAPPLIED_ENTRIES = 40

# Far more than a real command needs. One that never fits in a message would block the log.
_MAX_COMMAND_BYTES = 64_000

# Apply at most this many entries before telling the callers that wait for them.
_MAX_APPLY_BATCH = 10

# Waiting callers look again after this many seconds, even if nothing woke them.
_MAX_WAIT = 60.0

# The field of a log entry for each type of client command.
_COMMAND_FIELDS = {
    auction.CreateRequest: "create",
    auction.BidRequest: "bid",
    auction.CloseRequest: "close",
}

Task = Callable[[], None]


@dataclass(eq=False, slots=True)
class _Proposal:
    """An entry that waits to be added to the leader's log."""

    entry: cluster.LogEntry  # Its index, term and clock are set when it is added.
    deadline: float
    code: auction.ResultCode.ValueType | None = None  # None while it waits.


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
        # Leader only, set when it takes over. Nobody else changes its log while it leads,
        # so it need not read these from the disk while it holds the lock.
        self._first_index = 0  # Its first own entry. All entries from here have its term.
        self._last_index = 0
        self._commit_index = 0
        # Leader only: the next entry to send, and the last entry known to be copied.
        self._next_index: dict[str, int] = {}
        self._match_index: dict[str, int] = {}
        # Followers whose log did not match yet, with the size of the last step back.
        # They get no entries until it matches.
        self._searching: dict[str, int] = {}
        # The one worker that may send to each follower. Losing leadership clears it.
        self._senders: dict[str, object] = {}
        self._next_heartbeat: dict[str, float] = {}
        # New entries wait here, so that one disk save can add all of them. The queue has
        # its own lock, so entries can join while the node lock is held for a save.
        self._proposals: list[_Proposal] = []
        self._proposals_lock = threading.Lock()
        # Wakes waiting callers after entries were added or applied, or leadership ended.
        self._changed = threading.Condition(self._lock)
        # The last entry known to be applied, so that waiting callers need no disk read.
        self._applied_index = 0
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
                senders = self._reserve_senders(now)
                request = None
            elif self._monitor.election_timeout_expired(now):
                senders = {}
                request = self._start_election(now)
            else:
                return
        self._start_senders(senders)
        if request is not None:
            for peer_id in self._peer_ids:
                self._start_or_undo(partial(self._ask_for_vote, peer_id, request))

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
                # An empty heartbeat only reads. Merging needs the write lock of the
                # database, and could wait for it while entries are being applied.
                previous = request.prev_log_index, request.prev_log_term
                if request.entries:
                    matched = self._replication.merge_entries(*previous, request.entries).matched
                else:
                    matched = self._replication.matches_prefix(*previous)
                if not matched:
                    return cluster.AppendEntriesResponse(term=self._term, success=False)

                # 5. Entries past the matched index are not confirmed by this leader.
                match_index = request.prev_log_index + len(request.entries)
                progress = self._replication.progress()
                commit_index = min(request.leader_commit, match_index)
                if commit_index > progress.commit_index:
                    self._replication.advance_commit(commit_index)

            # 6. Success: the leader learns how much of its log is stored here. That
            # does not depend on applying, which is slow and happens in the background.
            response = cluster.AppendEntriesResponse(
                term=self._term, success=True, match_index=match_index
            )
            start_worker = (
                max(commit_index, progress.commit_index) > progress.last_applied
                and self._reserve_applying()
            )
        if start_worker:
            self._start_or_undo(self._apply_committed_entries, undo=self._release_applying)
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

    def submit(self, command: Mutation, *, deadline: float) -> auction.ClientResult:
        """Run a client command on the whole cluster and return its stored result.

        NOT_LEADER means that the command was not added. NO_QUORUM and RETRY mean that
        its outcome is unknown: it may still be applied later. The client must then try
        again with the same request ID. Raises ValueError for a malformed command.
        """
        field = _COMMAND_FIELDS.get(type(command))
        if field is None:
            raise ValueError(f"not a client command: {type(command).__name__}")
        entry = cluster.LogEntry(**{field: command})  # A copy, so the caller may reuse it.
        code = self._add_and_wait(entry, deadline)
        if code == auction.RESULT_CODE_OK:
            try:
                result = self._replication.result_at(entry.log_index)
                if result is None:
                    raise StorageError(f"applied entry {entry.log_index} has no result")
                if not self._is_too_late(deadline):  # Reading the result takes time too.
                    return result
                code = auction.RESULT_CODE_RETRY
            except StorageError as error:
                code = self._uncertain_after(error)
        return auction.ClientResult(
            code=code,
            request_id=getattr(entry, field).request_id,
            known_leader_id=self._other_leader(),
        )

    def read_barrier(self, *, deadline: float) -> ReadBarrierResult:
        """Call this before reading auction data, so that a read never returns old data.

        OK means that this node still led after the call began, and that it has applied
        everything that was committed before. The caller must then read local data with
        at least `applied_index` applied. With any other code it must not read at all.
        """
        # Only a leader with a majority can commit a new entry, so an old leader fails.
        entry = cluster.LogEntry(no_op=cluster.NoOp())
        code = self._add_and_wait(entry, deadline)
        if code == auction.RESULT_CODE_OK:
            return ReadBarrierResult(code, applied_index=entry.log_index)
        return ReadBarrierResult(code, known_leader_id=self._other_leader())

    def _add_and_wait(
        self, entry: cluster.LogEntry, deadline: float
    ) -> auction.ResultCode.ValueType:
        """OK only if exactly this entry was applied in time. Call without the lock."""
        code = self._propose(entry, deadline=deadline)
        if code != auction.RESULT_CODE_OK:
            return code
        try:
            code = self._wait_until_applied(entry, deadline)
        except StorageError as error:
            return self._uncertain_after(error)
        if code == auction.RESULT_CODE_OK and self._is_too_late(deadline):
            return auction.RESULT_CODE_RETRY  # The caller has stopped waiting for it.
        return code

    def _is_too_late(self, deadline: float) -> bool:
        return self._now() >= deadline

    def _uncertain_after(self, error: StorageError) -> auction.ResultCode.ValueType:
        """Stop this node, so that one with a working disk can take over."""
        with self._lock:
            self._stop_after_log_error(error)
        return auction.RESULT_CODE_RETRY

    def _other_leader(self) -> str | None:
        leader_id = self.leader_id()
        return leader_id if leader_id != self._node_id else None

    def _wait_until_applied(
        self, entry: cluster.LogEntry, deadline: float
    ) -> auction.ResultCode.ValueType:
        with self._lock:
            while True:
                leads = self._role == auction.NODE_ROLE_LEADER and self._term == entry.term
                applied = self._applied_index >= entry.log_index
                if applied or not leads or not self._wait_for_change(deadline):
                    break
        if applied and leads:
            return auction.RESULT_CODE_OK  # Nobody can replace an entry of the leader.

        # Another leader may have replaced the entry, so check what was really applied.
        progress = self._replication.progress()
        if progress.last_applied >= entry.log_index:
            term = self._replication.term_at(entry.log_index)
            if term is None:
                raise StorageError(f"applied entry {entry.log_index} is missing")
            if term == entry.term:
                return auction.RESULT_CODE_OK
        if leads and progress.commit_index < entry.log_index:
            return auction.RESULT_CODE_NO_QUORUM
        return auction.RESULT_CODE_RETRY

    def _propose(
        self, entry: cluster.LogEntry, *, deadline: float
    ) -> auction.ResultCode.ValueType:
        """Add an entry to the leader's log and start sending it. Call without the lock.

        Give an entry with only a command. OK means that it is saved here, with its index
        and term filled in, but not that it is committed. NOT_LEADER and NO_QUORUM mean
        that it was not added. RETRY means that saving failed, so it may be in the log.
        """
        self._validate_proposal(entry)
        if math.isnan(deadline):
            raise ValueError("the deadline is not a number")
        proposal = _Proposal(entry, deadline)
        with self._proposals_lock:
            self._proposals.append(proposal)
        while True:
            with self._lock:
                senders = self._add_or_wait(proposal)
            # Entries of other callers may have been added, even if this one still waits.
            self._start_senders(senders)
            if proposal.code is not None:
                return proposal.code

    def _validate_proposal(self, entry: cluster.LogEntry) -> None:
        """One bad entry would fail the whole group, or could never be applied."""
        command = entry.WhichOneof("command")
        if command is None:
            raise ValueError("the entry has no command")
        if command == "no_op":
            if entry.no_op.ByteSize() > 0:
                raise ValueError("a no-op must be empty")
        elif not getattr(entry, command).request_id.strip():
            raise ValueError("the command has no request ID")
        if entry.ByteSize() > _MAX_COMMAND_BYTES:
            raise ValueError(f"the command is larger than {_MAX_COMMAND_BYTES} bytes")

    def _start_senders(self, senders: dict[str, object]) -> None:
        for peer_id, sender in senders.items():
            self._start_or_undo(
                partial(self._send_entries, peer_id, sender),
                undo=partial(self._release_sender, peer_id, sender),
            )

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

    def _send_entries(self, peer_id: str, sender: object) -> None:
        """Runs in the background, so expected problems are logged instead of raised.

        Sends one message at a time until the follower has the whole log. The first
        message is sent even without entries, because it is also the heartbeat.
        """
        try:
            request = self._next_append(peer_id, sender, heartbeat=True)
            while request is not None:
                response = self._transport.append_entries(
                    peer_id, request, deadline=self._now() + self._rpc_deadline
                )
                self._handle_append_response(peer_id, sender, request, response)
                self._start_applying()
                request = self._next_append(peer_id, sender, heartbeat=False)
        except TransportError as error:
            # The follower may or may not have saved the entries, so assume nothing.
            logger.debug("no reply to entries from %s: %s", peer_id, error)
        except StorageError:
            logger.exception("could not use local storage while sending to %s", peer_id)
        finally:
            self._release_sender(peer_id, sender)

    def _next_append(
        self, peer_id: str, sender: object, *, heartbeat: bool
    ) -> cluster.AppendEntriesRequest | None:
        """Build the next message just before sending it, or return None to stop.

        The disk is read without the lock, because slow reads would delay the timer loop
        and with it the heartbeats. That is safe: the log only grows while this node
        leads, and if it stopped leading meanwhile, the check after reading notices it.
        """
        with self._lock:
            if self._senders.get(peer_id) is not sender:
                return None  # Not the leader any more, or leader again in a later term.
            term, commit_index = self._term, self._commit_index
            next_index = self._next_index[peer_id]
            searching = peer_id in self._searching
            has_entries = not searching and next_index <= self._last_index
            if not (heartbeat or searching or has_entries):
                # Release under the same lock, so a new entry cannot be overlooked.
                self._release_sender(peer_id, sender)
                return None
        try:
            prev_term = self._replication.term_at(next_index - 1)
            if prev_term is None:
                raise StorageError(f"log entry {next_index - 1} is missing")
            entries = self._batch_from(next_index) if has_entries else []
            if has_entries and not entries:
                raise StorageError(f"log entry {next_index} is missing")
        except StorageError as error:
            with self._lock:
                if self._senders.get(peer_id) is not sender:
                    return None  # A new leader may have replaced these entries.
                self._stop_after_log_error(error)
            raise
        with self._lock:
            if self._senders.get(peer_id) is not sender:
                return None
        return cluster.AppendEntriesRequest(
            term=term,
            leader_id=self._node_id,
            prev_log_index=next_index - 1,
            prev_log_term=prev_term,
            entries=entries,
            leader_commit=commit_index,
        )

    def _handle_append_response(
        self,
        peer_id: str,
        sender: object,
        request: cluster.AppendEntriesRequest,
        response: cluster.AppendEntriesResponse,
    ) -> None:
        with self._lock:
            self._monitor.record_peer_contact(peer_id, self._now())
            self._require_working_storage(response.term)
            if response.term > self._term:
                self._adopt_term(response.term)
                return
            # The lock was free during the call, so this node may have lost leadership.
            if self._senders.get(peer_id) is not sender:
                return
            if response.success:
                # Only what this request carried is confirmed, not the follower's whole log.
                confirmed = request.prev_log_index + len(request.entries)
                self._searching.pop(peer_id, None)
                if confirmed > self._match_index[peer_id]:
                    self._match_index[peer_id] = confirmed
                    self._commit_majority()
                self._next_index[peer_id] = self._match_index[peer_id] + 1
            elif request.prev_log_index > self._match_index[peer_id]:
                # The logs differ here, so ask about an earlier entry. Doubling the step
                # finds a match quickly in a long log. Going back too far is harmless,
                # because the follower keeps entries that it already has.
                step = max(1, 2 * self._searching.get(peer_id, 0))
                self._searching[peer_id] = step
                self._next_index[peer_id] = max(
                    request.prev_log_index + 1 - step, self._match_index[peer_id] + 1
                )
            else:
                # It confirmed this position before, and every log matches at zero.
                logger.error("%s refused entry %d, which it had confirmed", peer_id,
                             request.prev_log_index)
                self._release_sender(peer_id, sender)  # Do not ask again in a loop.

    def _release_sender(self, peer_id: str, sender: object) -> None:
        with self._lock:
            if self._senders.get(peer_id) is sender:
                del self._senders[peer_id]

    def _start_or_undo(self, task: Task, undo: Task | None = None) -> None:
        """Start a background task. Call this without the lock, as it may run at once."""
        try:
            self._run_in_background(task)
        except RuntimeError:  # The computer has no thread left. A later call tries again.
            logger.exception("%s could not start a background task", self._node_id)
            if undo is not None:
                undo()

    def _start_applying(self) -> None:
        """Start the worker if committed entries are waiting. Call without the lock.

        The leader checks this after every reply, not only after a commit. Entries can
        still wait from before its election, for example when applying failed then.
        """
        with self._lock:
            start_worker = (
                self._commit_index > self._applied_index and self._reserve_applying()
            )
        if start_worker:
            self._start_or_undo(self._apply_committed_entries, undo=self._release_applying)

    def _apply_committed_entries(self) -> None:
        """Runs in the background until every committed entry is applied.

        Committed entries never change, so applying them needs no lock. Votes and
        heartbeats continue meanwhile, and may commit more entries for the next round.
        """
        try:
            while True:
                with self._lock:
                    progress = self._replication.progress()
                    # The last round has results for waiting callers and room for new entries.
                    self._applied_index = progress.last_applied
                    self._changed.notify_all()
                    if progress.last_applied >= progress.commit_index:
                        # Still under the lock, so a new commit cannot be overlooked.
                        self._applying = False
                        return
                self._replication.apply_committed(
                    min(progress.commit_index, progress.last_applied + _MAX_APPLY_BATCH)
                )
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
            progress = self._replication.progress()
            first_index = progress.last_log_index + 1
            self._replication.append_local(
                cluster.LogEntry(
                    log_index=first_index,
                    term=self._term,
                    logical_clock=self._clock.tick(),
                    no_op=cluster.NoOp(),
                )
            )
        self._role = auction.NODE_ROLE_LEADER
        self._leader_id = self._node_id
        self._first_index = self._last_index = first_index
        self._commit_index = progress.commit_index
        self._applied_index = max(self._applied_index, progress.last_applied)
        self._next_index = {peer_id: first_index for peer_id in self._peer_ids}
        self._match_index = {peer_id: 0 for peer_id in self._peer_ids}
        self._searching = {}
        self._senders = {}
        # The first heartbeats are due immediately.
        self._next_heartbeat = dict.fromkeys(self._peer_ids, -math.inf)
        logger.info("%s became leader for term %d", self._node_id, self._term)

    def _candidate_log_is_current(self, request: cluster.RequestVoteRequest) -> bool:
        """Compare the last entry's term first; the index only breaks a tie."""
        with self._log_errors_stop_node():
            own = self._replication.progress()
        return (request.last_log_term, request.last_log_index) >= (
            own.last_log_term,
            own.last_log_index,
        )

    def _add_or_wait(self, proposal: _Proposal) -> dict[str, object]:
        """Add all waiting entries, or wait for a change. Returns the senders to start.

        Only the caller whose entry is first in the queue adds entries, for everyone. The
        others wait until it has done that, or until their own entry is the first one.
        """
        if proposal.code is not None:
            return {}  # Another caller added it.
        now = self._now()
        if self._role != auction.NODE_ROLE_LEADER:
            self._give_up(proposal, auction.RESULT_CODE_NOT_LEADER)
            return {}
        if now >= proposal.deadline:
            self._give_up(proposal, auction.RESULT_CODE_NO_QUORUM)
            return {}
        with self._proposals_lock:
            is_first = self._proposals[0] is proposal
        if is_first and self._add_proposals(now):
            return self._reserve_senders(now, all_followers=True)
        # Adding may have ended leadership, and then nothing would wake this caller again.
        if proposal.code is None and self._role == auction.NODE_ROLE_LEADER:
            self._wait_for_change(proposal.deadline)
        return {}

    def _wait_for_change(self, deadline: float) -> bool:
        """Release the lock until something changed. False if the deadline has passed."""
        remaining = deadline - self._now()
        if remaining <= 0:
            return False
        self._changed.wait(min(remaining, _MAX_WAIT))
        return True

    def _give_up(self, proposal: _Proposal, code: auction.ResultCode.ValueType) -> None:
        proposal.code = code
        with self._proposals_lock:
            self._proposals.remove(proposal)
        self._changed.notify_all()  # Another entry may be the first one now.

    def _add_proposals(self, now: float) -> bool:
        """Save as many waiting entries as there is room for. False if none was saved."""
        group: list[_Proposal] = []
        same_no_op: list[_Proposal] = []
        code = auction.RESULT_CODE_RETRY
        try:
            with self._log_errors_stop_node():
                unapplied = self._last_index - self._applied_index
                room = _MAX_UNAPPLIED_ENTRIES - unapplied
                group, same_no_op = self._take_proposals(room, now)
                if not group:
                    return False
                for index, proposal in enumerate(group, start=self._last_index + 1):
                    proposal.entry.log_index = index
                    proposal.entry.term = self._term
                    proposal.entry.logical_clock = self._clock.tick()
                merged = self._replication.merge_entries(
                    self._last_index,
                    self._term,  # Its first own entry comes before every client entry.
                    [proposal.entry for proposal in group],
                )
                if not merged.matched:
                    raise StorageError("the log changed while entries were added")
            self._last_index += len(group)
            code = auction.RESULT_CODE_OK
        except StorageError:
            pass  # The node has stopped leading, and the error is already in its log.
        finally:
            # Also after an unexpected error, so that nobody waits for a lost entry.
            for proposal in same_no_op:
                proposal.entry.CopyFrom(self._no_op_in(group))
            for proposal in group + same_no_op:
                proposal.code = code
            self._changed.notify_all()
        return code == auction.RESULT_CODE_OK

    def _take_proposals(
        self, room: int, now: float
    ) -> tuple[list[_Proposal], list[_Proposal]]:
        """Take the oldest entries, but leave expired ones for their callers to remove.

        All no-ops that wait now can share the first one, as it is added after all of them
        arrived. They are returned separately, and take no room in the log.
        """
        group: list[_Proposal] = []
        same_no_op: list[_Proposal] = []
        with self._proposals_lock:
            left = []
            for proposal in self._proposals:
                if now >= proposal.deadline:
                    left.append(proposal)
                elif proposal.entry.HasField("no_op") and self._no_op_in(group) is not None:
                    same_no_op.append(proposal)
                elif len(group) < room:
                    group.append(proposal)
                else:
                    left.append(proposal)
            self._proposals = left
        return group, same_no_op

    @staticmethod
    def _no_op_in(group: list[_Proposal]) -> cluster.LogEntry | None:
        return next((p.entry for p in group if p.entry.HasField("no_op")), None)

    def _reserve_senders(
        self, now: float, *, all_followers: bool = False
    ) -> dict[str, object]:
        """Followers that are due for a message and are not being sent one already."""
        senders = {
            peer_id: object()
            for peer_id in self._peer_ids
            if peer_id not in self._senders
            and (all_followers or now >= self._next_heartbeat[peer_id])
        }
        self._senders.update(senders)
        self._next_heartbeat.update(dict.fromkeys(senders, now + self._heartbeat_interval))
        return senders

    def _batch_from(self, index: int) -> list[cluster.LogEntry]:
        batch, size = [], 0
        for entry in self._replication.entries_from(index, limit=_MAX_BATCH_ENTRIES):
            size += entry.ByteSize()
            if batch and size > _MAX_BATCH_BYTES:  # A single large entry is still sent.
                break
            batch.append(entry)
        return batch

    def _commit_majority(self) -> None:
        """Commit the last entry that a majority has saved, if it is from this term.

        A later leader can still replace an older entry, even one that a majority has.
        Such an entry is committed together with the first one of this term after it.
        """
        # The leader's own copy counts too. Nodes that are down count as zero.
        saved = sorted([self._last_index, *self._match_index.values()], reverse=True)
        index = saved[self._majority - 1]
        if index <= self._commit_index or index < self._first_index:
            return
        with self._log_errors_stop_node():
            # The leader counted its own copy, so make sure that it still has the entry.
            if self._replication.term_at(index) != self._term:
                raise StorageError(f"log entry {index} is missing")
            self._replication.advance_commit(index)
        self._commit_index = index
        logger.debug("%s committed entry %d in term %d", self._node_id, index, self._term)

    def _reserve_applying(self) -> bool:
        """True if the caller must start the worker once it has released the lock."""
        if self._applying or self._now() < self._next_apply:
            return False
        self._applying = True
        return True

    def _release_applying(self) -> None:
        with self._lock:
            self._applying = False

    def _adopt_term(self, term: int) -> None:
        """Move to a higher term as a follower with no vote and no known leader."""
        self._save_hard_state(term, None)
        self._step_down()

    def _step_down(self) -> None:
        self._role = auction.NODE_ROLE_FOLLOWER
        self._leader_id = None
        self._votes = set()
        self._senders = {}  # Workers that still run must stop sending.
        self._changed.notify_all()  # Callers that wait must not wait for this node.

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
