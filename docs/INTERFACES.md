# Interfaces

Source of truth: [auction.proto](../proto/auction.proto), [cluster.proto](../proto/cluster.proto), and [contracts.py](../src/contracts.py). Everything described here is an implementation contract, not operational behavior.

## Unary gRPC

| Owner / caller | Method | Request → response | Semantics |
| --- | --- | --- | --- |
| Saad / clients | `CreateAuction` | `CreateRequest` → `ClientResult` | Create an open auction with a unique ID and positive starting price. |
| Saad / clients | `PlaceBid` | `BidRequest` → `ClientResult` | Apply the bid in log order only if the auction is open and the bid meets the price rule. |
| Saad / clients | `GetAuction` | `AuctionQuery` → `ClientResult` | Barrier then atomic snapshot; return `NOT_FOUND` for a missing auction. |
| Saad / clients | `CloseAuction` | `CloseRequest` → `ClientResult` | Close once, including without bids; never reopen. |
| Saad / clients | `GetWinner` | `AuctionQuery` → `ClientResult` | Barrier then atomic snapshot. `NOT_FOUND` if missing, `STILL_OPEN` if open, `NO_BIDS` if closed without bids, otherwise `OK` with the winning UUID, display name, and amount in `auction.highest_bidder_id`, `auction.highest_bidder_name`, and `auction.highest_bid_lkr`. |
| Saad / clients and operator | `GetNodeStatus` | `StatusQuery` → `NodeStatus` | Local inspection on any healthy node; no quorum. Reports current role/term, optional leader/vote, log and apply progress, logical clock and suspicion. |
| Zayyan / candidate via transport | `RequestVote` | `RequestVoteRequest` → `RequestVoteResponse` | Term, candidate ID, last index/term, and RPC clock. Return current term, vote decision and response clock; persist any term/vote change before responding. |
| Zayyan / leader via transport | `AppendEntries` | `AppendEntriesRequest` → `AppendEntriesResponse` | Term, leader ID, previous index/term, contiguous entries, leader commit and RPC clock. Return current term, success, optional matched index and response clock. No entries means heartbeat. |

RPC messages and enums use the versioned `auction.v1` and `auction.cluster.v1` packages. Protobuf annotations determine scalar and message presence. Monetary values use signed int64 whole LKR; terms, indexes and clock values use uint64 on the wire. Validate peer IDs against membership; validate meaningful counters, prefix sentinels, term/index bounds, contiguous entries, and presence of exactly one log command. Reject malformed peer messages with gRPC `INVALID_ARGUMENT`, distinct from a well-formed negative decision (`vote_granted=false` or `success=false`). Do not reset timers or perform a consensus state transition based on malformed input. Local persistence failure must not become a positive acknowledgement; fail the operation (e.g. gRPC `INTERNAL`) and stop serving authoritative work if invariants cannot be guaranteed. Concurrent handlers serialize consensus transitions and use copied protobuf messages at shared boundaries.

| Request | Named fields and wire types |
| --- | --- |
| `CreateRequest` | `request_id`, `auction_id`, `item_name`: string; `starting_price_lkr`: int64 |
| `BidRequest` | `request_id`, `auction_id`, `bidder_id`: string; `amount_lkr`: int64; `bidder_name`: optional string on the wire, required for new bids |
| `CloseRequest` | `request_id`, `auction_id`: string |
| `AuctionQuery` | `auction_id`: string |
| `StatusQuery` | No fields |
| `RequestVoteRequest` | `candidate_id`: string; `term`, `last_log_index`, `last_log_term`, `logical_clock`: uint64 |
| `AppendEntriesRequest` | `leader_id`: string; `term`, `prev_log_index`, `prev_log_term`, `leader_commit`, `logical_clock`: uint64; `entries`: repeated `LogEntry` |

### Auction commands, results and retries

- Validate shape before proposing: nonempty request and auction IDs, nonempty item name for create, valid bidder UUID and nonblank display name for bid, and positive integer amounts. Compare request and auction IDs as exact strings. Return `INVALID_INPUT` for malformed input, without reserving its request ID. Read queries require a nonempty auction ID.
- For a well-formed committed mutation, resolve request identity first. The recorded kind and all defined payload fields (including `bidder_name` for bids) form the identity; log term/index, gRPC metadata, unknown protobuf fields and clocks do not. Identical retries return the original result (including original index, message and snapshot); a different payload under the same request ID yields `ID_CONFLICT` without modifying the first record. Only the first outcome is recorded under a request ID; record the result for each applied mutation's log index even on duplicate/conflict.
- For new requests: create returns `ALREADY_EXISTS` if the ID exists. Bid and close return `NOT_FOUND` if missing and `AUCTION_CLOSED` if already closed. An open auction accepts a first bid at or above the starting price, then only strictly higher bids; lower or equal subsequent bids return `BID_TOO_LOW`. Closure is explicit and permanent. A bidless close succeeds but the closed auction has no winner. Persist final deterministic results for both accepted and rejected commands; snapshots on successful mutations capture post-apply state, and final rejection responses need not expose a snapshot.
- Final mutation replies carry the request ID and outcome index, never a live leader hint in their stored result. Authoritative read results carry the captured applied index (including absence); unless missing, reads include the relevant snapshot. No-bid snapshots omit all three highest-bid fields; a newly accepted bid sets all three together.
- `NOT_LEADER` can include an advisory known leader ID; it may be absent or outdated. `NO_QUORUM` means the handler did not obtain majority confirmation within its budget, not that the entry can never commit. `RETRY` covers transient uncertainty such as a leadership change while waiting. gRPC `UNAVAILABLE` can be transient; `DEADLINE_EXCEEDED` or a lost response can leave an unknown outcome. The application result codes are distinct from gRPC status codes. `*_UNSPECIFIED` is not a valid emitted outcome.
- Use bounded attempts and an overall deadline, with delay/backoff as budget permits. Do not cycle indefinitely on hints, keep the same request ID and payload after uncertain outcomes, and never turn uncertainty into a brand-new write by changing its ID. The server need not cancel a proposal that has reached the log when the client stops waiting.

**Worked example (not an executed test):** `r1` creates A001, Laptop, starting at LKR 50,000. `r2` records Alice's LKR 55,000 bid; `r3` records Bob's LKR 60,000 bid. A new request bidding LKR 60,000 after Bob receives `BID_TOO_LOW`. `r4` closes A001. `GetWinner(A001)` now returns `OK` with Bob and LKR 60,000. A retry of `r2` still returns the stored Alice result; changing the amount under `r2` returns `ID_CONFLICT`.

### Bidder identity and winner display

Each client profile generates a UUID once, persists it locally, and reuses it across sessions. Send the full UUID in standard hyphenated form as `bidder_id` and the user's chosen display name as `bidder_name`. Different profiles may use identical names. Compare identities by the complete UUID; the name is presentation data, not proof of identity. Retries must preserve the original request ID, auction ID, bidder UUID, display name, and amount exactly, even if the profile name has since changed.

An accepted bid atomically replaces the highest amount, UUID, and display name with the values from that bid. A rejected bid leaves all three unchanged. The name is the one supplied when the winning bid was accepted, not a lookup of the profile's current name. No authentication, registration, passwords, NIC numbers, birthdays, or users table are part of this design.

For a successful winner response, the CLI displays `Winner: Bob (A82F91BC...)`. Take the first eight hexadecimal characters of the winner's UUID in uppercase, followed by three dots. Use the full UUID for comparisons and database keys, never the displayed prefix.

### Compatibility with older messages

- **Protobuf wire compatibility:** `BidRequest.bidder_name` (field 5) and `Auction.highest_bidder_name` (field 7) are additive optional strings. Current readers can decode older bytes and detect field absence. Older readers can read known fields in newer messages, ignoring the new fields. This also applies to bids inside log entries and snapshots inside client results.
- **Application validation:** A new bid submitted by an older client without a name, or with an invalid UUID or blank name, returns `INVALID_INPUT` before proposal. Wire compatibility does not make that request valid. During replay, already-committed legacy bids are not revalidated as new submissions: preserve their recorded ID, outcome, and absent name without guessing a name or assigning a new UUID. Upgrade all replicas before admitting named bids so state application and deduplication agree across nodes.
- **Legacy read snapshots:** An old winning bid can have an amount and ID but no name. Keep the missing name absent rather than treating it as an empty name or as `NO_BIDS`. For a legacy winner with a valid UUID, the CLI can show `Winner: Unknown bidder (A82F91BC...)`. If the old ID is not a UUID, show the original identifier labelled as a legacy ID instead of abbreviating it as a UUID. The next accepted new bid replaces all three highest-bid fields.

## In-process contracts

Signatures below omit only `self`. `auction` and `cluster` refer to the generated protobuf modules; `Mutation` is `auction.CreateRequest | auction.BidRequest | auction.CloseRequest`. Shared dataclasses are defined in [contracts.py](../src/contracts.py). Protobuf values are mutable: inputs must not be mutated concurrently by their caller, and responses/snapshots must be detached copies. Except for the thread-confined `AuctionTransaction` and its synchronous state-machine call, implementations support concurrent calls. Methods with `now` or `deadline` use process-local monotonic seconds; never transmit these values across RPCs.

### LogicalClock — Hashim; called by consensus and the cluster adapters

| Signature | Behavior |
| --- | --- |
| `tick() -> int` | Atomic local event tick; take a fresh value at each actual peer send. |
| `update(remote_clock: int) -> int` | Atomic receive event update higher than both the local and validated remote value; validate nonnegative wire range at boundaries. |
| `value() -> int` | Observe the current value without ticking. |
| `simulated_wall_time() -> datetime` | Timezone-aware UTC wall time with the current simulated offset. |
| `set_physical_offset_ms(offset_ms: int) -> None` | Atomically set a signed millisecond offset; never changes timeouts or auction order. |

Do not silently wrap at a clock bound. Use a distinct process incarnation ID in traces on restart; the logical clock may start at zero for that incarnation. Do not assert cross-restart local happened-before based on counter values alone. Preserved log entries keep original clock values. Logical clocks preserve observed causal edges but cannot identify every concurrent event; neither logical time nor simulated wall time is a deadline source. Peer adapters/transport stamp sends and merge receives; if an injected delay precedes an actual send, stamp at dispatch rather than at fault scheduling. Preserve correlation metadata on both directions.

### FailureMonitor — Dishandanth; called by consensus and local diagnostics

| Signature | Behavior |
| --- | --- |
| `reset_election_deadline(now: float) -> None` | Atomically sample a fresh relative duration from configured bounds. |
| `election_timeout_expired(now: float) -> bool` | True at or beyond the deadline; does not start elections. |
| `record_peer_contact(peer_id: str, now: float) -> None` | Update valid peer contact for suspicion; never resets election deadline. |
| `record_leader_contact(leader_id: str, now: float) -> None` | Record valid leader contact and peer observation; no implicit election reset. |
| `suspected_peers(now: float) -> tuple[str, ...]` | Return suspected configured peers (not self); these still count in membership. |
| `snapshot(now: float) -> FailureSnapshot` | Atomic deadline, last leader contact (if any), observed peer contacts and suspicion. Omit unknown contacts. |

Monitor is initialized with a deadline before timers start; keep observations in memory only. Caller passes only valid peer IDs and ignores stale/malformed messages for timer eligibility. Consensus explicitly resets at startup, beginning an election, granting a valid vote (including to the same candidate), and receiving well-formed AppendEntries from a recognized current-term leader (including after a higher term transition and even when the log prefix differs). Denied votes, stale-term messages, malformed traffic and arbitrary peer responses never reset it. Expiry can be used as suspicion evidence but is not proof a peer is down. Use a documented configurable/basic suspicion threshold in experiments; suspicions never affect safety decisions.

### Consensus — Zayyan; called by server timer, cluster adapter and auction adapter

| Signature | Behavior |
| --- | --- |
| `on_timer(now: float) -> None` | Schedule heartbeat/replication or eligible election work; do not block the timer loop on peer I/O. |
| `handle_request_vote(request: cluster.RequestVoteRequest) -> cluster.RequestVoteResponse` | Validate, re-evaluate term/freshness and persist term/vote atomically before responding. |
| `handle_append_entries(request: cluster.AppendEntriesRequest) -> cluster.AppendEntriesResponse` | Validate/advance term and confirm durable prefix and batch, cap commit at the matched index, and trigger ordered application. |
| `submit(command: Mutation, *, deadline: float) -> auction.ClientResult` | If admitted, wait for matching proposal commitment and applied result, or return redirection/uncertainty within deadline. Do not mistake a replacement entry at the same index for your proposal. |
| `read_barrier(*, deadline: float) -> ReadBarrierResult` | Propose fresh current-term no-op and wait for commit and application. `OK` carries the barrier index in `applied_index`; the caller checks snapshot index is at least that value. On failure return leadership/quorum/retry code, no applied index, optional advisory leader. |
| `status() -> auction.NodeStatus` | Assemble a local diagnostic snapshot; keep log progress fields internally coherent. |
| `leader_id() -> str \| None` | Obtain an advisory cached leader, not evidence of authority; absent when unknown. |

Role/term transitions and changing replication progress are serialized; condition waits release locks and asynchronous work is revalidated on completion. The auction adapter derives its absolute budget from the smaller of remaining gRPC deadline and configured operation budget and uses that same budget through the final read snapshot. An already expired deadline admits no new operation. Timeouts or step-down may leave a pending mutation uncertain. Vote/append requests and responses preserve valid rejections separately from failures of persistence or transport. Restart reconstructs durable progress before serving; only committed entries may be replayed.

### HardStateStore — Saad; called by consensus

| Signature | Behavior |
| --- | --- |
| `load_hard_state() -> HardState` | Return one coherent durable `term`, `voted_for` pair. A genuinely new DB starts at `(0, None)`; corruption or a failed read is not a fresh start. |
| `save_hard_state(state: HardState) -> None` | Atomically write both fields durably before returning. Reject decreased terms, invalid records or changed/cleared vote within a term once cast. Re-saving the same state is safe. |

### Replication — Saad; called by consensus, startup recovery and auction adapter

| Signature | Behavior |
| --- | --- |
| `progress() -> LogProgress` | Atomic read of last index/term, durable commit and applied indexes, without a continuity scan. For an empty log all four are zero. |
| `validated_progress() -> LogProgress` | Read those values and check index continuity through the observed tail in the same snapshot. Raise `StorageError` on detected inconsistency or read failure; never fall back to ordinary progress. |
| `term_at(index: int) -> int \| None` | Zero for sentinel index 0, `None` for a positive index beyond tail, otherwise stored term. |
| `entries_from(index: int, *, limit: int) -> tuple[cluster.LogEntry, ...]` | Detached contiguous batch at or after start, capped by positive limit; positive index beyond tail returns empty. |
| `append_local(entry: cluster.LogEntry) -> None` | Durably append exactly at next index; malformed entries, missing command, or non-tail position are errors. Caller reserves index under consensus serialization. |
| `matches_prefix(index: int, term: int) -> bool` | Check sentinel or stored index/term. Missing/mismatching prefix is false. Does not reserve the prefix for later writes. |
| `merge_entries(prev_index: int, prev_term: int, entries: Sequence[cluster.LogEntry]) -> MergeResult` | In one durable transaction recheck prefix, verify valid contiguous entries, skip exact duplicates, and replace only a conflicting uncommitted suffix. Mismatched prefix returns `(False, None)`; success returns `(True, prev_index + len(entries))`. Heartbeats never truncate, and repeated matching batches do not delete later entries. Fail on committed conflicts or same-term/index with different content. |
| `reconcile_follower(prev_index: int, prev_term: int, entries: Sequence[cluster.LogEntry], leader_commit: int) -> MergeResult` | Apply the same reconciliation rules. A mismatch leaves log and commit unchanged. On a match, atomically persist any log changes and advance commitment to `max(existing_commit, min(leader_commit, request_match_index))`. A satisfied empty heartbeat stays read-only. Return success only after required persistence; never apply entries. |
| `advance_commit(through_index: int) -> None` | Persist new watermark only when higher and within the log. Lower/equal requests are no-ops; beyond tail fails. Caller supplies an index justified by consensus. |
| `apply_committed(through_index: int) -> None` | Apply unapplied entries in increasing order through the requested durable index. Repeat/lower calls are no-ops; beyond commit fails. Resume through the persisted watermark on restart. |
| `result_at(index: int) -> auction.ClientResult \| None` | Detached applied mutation result for that index; absent for no-op, unapplied or missing entry. |
| `auction_snapshot(auction_id: str) -> AuctionSnapshot` | Read auction (or `None`) and applied index in a single read transaction. Local only; auction adapter checks the applied barrier. |
| `recorded_request(request_id: str) -> RecordedRequest \| None` | Local durable first outcome and typed command for the ID, or absence. Not an authority shortcut for an isolated replica. |

Negative or invalid indexes and malformed inputs raise `ValueError`; index 0 is legal only for a sentinel, progress watermark, or predecessor (not a stored entry, slice start or result index). Operational persistence faults or log invariants violated in storage raise `StorageError`; do not mask errors as missing records. Application serializes with other application calls; each entry's auction updates, dedup record, per-index outcome and applied position commit together, or all roll back. An earlier entry may be durable when a later entry fails, making replay safe.

**Consensus adoption is pending.** Before campaigning and again before leader promotion, consensus must use `validated_progress()` under serialized node ownership. Consensus still validates the leader and term before calling `reconcile_follower()`. Its `MergeResult.match_index` is the prefix confirmed by that request, not the durable commit index. After a match, read durable `progress()` separately and schedule background application if `commit_index > last_applied`, even if the request did not advance commitment. If that read fails, report the storage error without acknowledging that request; reconciliation may already be durable and retry or recovery must still discover unapplied work. Use one consensus and application owner per database. Leader-side quorum commitment still uses standalone `advance_commit()`.

### AuctionTransaction and StateMachine — Saad; called by replication and its state machine

| Signature | Behavior |
| --- | --- |
| `get_auction(auction_id: str) -> auction.Auction \| None` | Read a detached auction or absence inside the application transaction. |
| `put_auction(snapshot: auction.Auction) -> None` | Stage a replacement snapshot in that transaction. Values are not visible outside until commit. |
| `get_request(request_id: str) -> RecordedRequest \| None` | Read detached first result and original command, or absence. |
| `put_request(request_id: str, record: RecordedRequest) -> None` | Stage the first result and command; never overwrite a prior record (attempt signals invariant failure). |
| `apply(entry: cluster.LogEntry, transaction: AuctionTransaction) -> auction.ClientResult \| None` | Dispatch the oneof command; mutation returns deterministic stored result, no-op returns `None`. No I/O beyond provided transaction, no clocks/randomness/network, and no transaction commit here. |

Replication only calls `apply` for the next committed entry. Repeated log application is prevented by transactional progress; logical mutations at different indexes with the same request ID are deduplicated by the state machine. On any transactional error, propagate the error so the caller rolls back. Rejections like `BID_TOO_LOW` are normal results, not exceptions.

### PeerTransport — Zayyan (gRPC) and Dishandanth (fault wrapper); called by consensus

| Signature | Behavior |
| --- | --- |
| `request_vote(peer_id: str, request: cluster.RequestVoteRequest, *, deadline: float) -> cluster.RequestVoteResponse` | Deliver a unary vote call to the selected peer within the remaining budget. |
| `append_entries(peer_id: str, request: cluster.AppendEntriesRequest, *, deadline: float) -> cluster.AppendEntriesResponse` | Deliver a unary append/heartbeat call to the selected peer within the remaining budget. |

The configured peer ID resolves to the endpoint; use absolute deadlines locally, translate to remaining time at dispatch and preserve it through injected delays. The decorator can delay, drop, block and restore links without changing consensus. Unknown peer IDs are caller errors; deadline/network failures raise `TransportError` (chain the original gRPC error where present). Valid negative responses remain typed responses, not exceptions. Positive reply receipt never itself triggers a commit; consensus rechecks role, term, and which request this response acknowledges. No durability in transport.
