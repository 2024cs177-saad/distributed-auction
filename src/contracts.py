"""In-process contracts; protocols describe future implementations only.

See docs/INTERFACES.md for ownership, invariants and failure semantics.
Run scripts/generate_proto.py before importing this module.
"""

from dataclasses import dataclass
from datetime import datetime
from typing import Protocol, Sequence, TypeAlias

from proto import auction_pb2 as auction
from proto import cluster_pb2 as cluster

Mutation: TypeAlias = auction.CreateRequest | auction.BidRequest | auction.CloseRequest


class StorageError(Exception):
    """Local durability, transaction or consistency failure; never acknowledge it."""


class TransportError(Exception):
    """No valid peer response (deadline, unavailable, injected drop, etc.)."""


@dataclass(frozen=True, slots=True)
class HardState:
    term: int
    voted_for: str | None


@dataclass(frozen=True, slots=True)
class LogProgress:
    last_log_index: int
    last_log_term: int
    commit_index: int
    last_applied: int


@dataclass(frozen=True, slots=True)
class FailureSnapshot:
    election_deadline: float
    last_leader_contact: float | None
    last_peer_contacts: tuple[tuple[str, float], ...]
    suspected_peers: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class MergeResult:
    matched: bool
    match_index: int | None


@dataclass(frozen=True, slots=True)
class AuctionSnapshot:
    auction: auction.Auction | None
    applied_index: int


@dataclass(frozen=True, slots=True)
class RecordedRequest:
    command: Mutation
    result: auction.ClientResult


@dataclass(frozen=True, slots=True)
class ReadBarrierResult:
    code: auction.ResultCode.ValueType
    applied_index: int | None = None
    known_leader_id: str | None = None


class LogicalClock(Protocol):
    """Thread-safe Lamport and simulated UTC clock; neither drives deadlines."""

    def tick(self) -> int: ...
    def update(self, remote_clock: int) -> int: ...
    def value(self) -> int: ...
    def simulated_wall_time(self) -> datetime: ...
    def set_physical_offset_ms(self, offset_ms: int) -> None: ...


class FailureMonitor(Protocol):
    """Monotonic-time observations. Consensus alone authorizes election resets."""

    def reset_election_deadline(self, now: float) -> None: ...
    def election_timeout_expired(self, now: float) -> bool: ...
    def record_peer_contact(self, peer_id: str, now: float) -> None: ...
    def record_leader_contact(self, leader_id: str, now: float) -> None: ...
    def suspected_peers(self, now: float) -> tuple[str, ...]: ...
    def snapshot(self, now: float) -> FailureSnapshot: ...


class Consensus(Protocol):
    """Thread-safe coordination; never hold state or DB locks over peer calls."""

    def on_timer(self, now: float) -> None: ...
    def handle_request_vote(
        self, request: cluster.RequestVoteRequest
    ) -> cluster.RequestVoteResponse: ...
    def handle_append_entries(
        self, request: cluster.AppendEntriesRequest
    ) -> cluster.AppendEntriesResponse: ...
    def submit(self, command: Mutation, *, deadline: float) -> auction.ClientResult: ...
    def read_barrier(self, *, deadline: float) -> ReadBarrierResult: ...
    def status(self) -> auction.NodeStatus: ...
    def leader_id(self) -> str | None: ...


class HardStateStore(Protocol):
    """Persist the term and vote as a single atomic record before responding."""

    def load_hard_state(self) -> HardState: ...
    def save_hard_state(self, state: HardState) -> None: ...


class Replication(Protocol):
    """Durable local log and applied state; consensus decides when to commit."""

    def progress(self) -> LogProgress: ...
    def validated_progress(self) -> LogProgress:
        """Read one durable snapshot and check continuity through its tail.

        Raise StorageError on detected inconsistency or read failure; do not
        fall back to unchecked progress.
        """
        ...

    def term_at(self, index: int) -> int | None: ...
    def entries_from(self, index: int, *, limit: int) -> tuple[cluster.LogEntry, ...]: ...
    def append_local(self, entry: cluster.LogEntry) -> None: ...
    def matches_prefix(self, index: int, term: int) -> bool: ...
    def merge_entries(
        self, prev_index: int, prev_term: int, entries: Sequence[cluster.LogEntry]
    ) -> MergeResult: ...
    def reconcile_follower(
        self,
        prev_index: int,
        prev_term: int,
        entries: Sequence[cluster.LogEntry],
        leader_commit: int,
    ) -> MergeResult:
        """Validate and reconcile; on a match, atomically advance bounded commitment.

        Use max(existing_commit, min(leader_commit, request_match_index)).
        A mismatch does not write. A satisfied empty heartbeat stays read-only.
        Return a positive match only after required persistence; never apply entries.
        """
        ...

    def advance_commit(self, through_index: int) -> None: ...
    def apply_committed(self, through_index: int) -> None: ...
    def result_at(self, index: int) -> auction.ClientResult | None: ...
    def auction_snapshot(self, auction_id: str) -> AuctionSnapshot: ...
    def recorded_request(self, request_id: str) -> RecordedRequest | None: ...


class AuctionTransaction(Protocol):
    """State and dedup access inside one application transaction; never escapes it."""

    def get_auction(self, auction_id: str) -> auction.Auction | None: ...
    def put_auction(self, snapshot: auction.Auction) -> None: ...
    def get_request(self, request_id: str) -> RecordedRequest | None: ...
    def put_request(self, request_id: str, record: RecordedRequest) -> None: ...


class StateMachine(Protocol):
    """Deterministically stage changes and result for the next committed entry."""

    def apply(
        self, entry: cluster.LogEntry, transaction: AuctionTransaction
    ) -> auction.ClientResult | None: ...


class PeerTransport(Protocol):
    """Blocking unary RPC boundary; deadlines are absolute monotonic seconds."""

    def request_vote(
        self, peer_id: str, request: cluster.RequestVoteRequest, *, deadline: float
    ) -> cluster.RequestVoteResponse: ...
    def append_entries(
        self, peer_id: str, request: cluster.AppendEntriesRequest, *, deadline: float
    ) -> cluster.AppendEntriesResponse: ...
