# Architecture

The application demonstrates strong consistency for an academic auction despite conflicting concurrent requests, process crashes and restarts, delayed or dropped messages, partitions, and skewed clocks. The diagrams describe the **target design**, not a running cluster. See [Interfaces](INTERFACES.md) for the wire and in-process contracts.

```mermaid
flowchart LR
    C1[CLI client] -->|AuctionService| L[Leader]
    C2[Concurrent clients] -->|AuctionService| L
    C2 -->|Local status or redirect| F1[Follower]
    L <-->|ClusterService| F1
    L <-->|ClusterService| F2[Follower]
    L <-->|Five-node mode| F3[Optional follower]
    L <-->|Five-node mode| F4[Optional follower]
    L --- D1[(Node DB)]
    F1 --- D2[(Node DB)]
    F2 --- D3[(Node DB)]
    F3 --- D4[(Node DB)]
    F4 --- D5[(Node DB)]
```

Use three or five identical independent processes. Roles change; IDs and membership do not. Each process serves the same RPCs and has its own durable SQLite DB. Three nodes require two copies for majority; five require three. Clients can start at any node and follow an advisory leader hint for authoritative operations. Deployment options are separate native processes or containers with distinct persistent volumes.

```mermaid
flowchart TD
    N[Node wiring and config] --> AS[AuctionService]
    N --> CS[ClusterService]
    AS --> CO[Consensus]
    AS --> R[Replication]
    CS --> CO
    CS --> T[Logical clock and tracing]
    CO --> T
    CO --> F[Failure monitor]
    CO --> P[Fault-aware peer transport]
    P --> G[gRPC peer transport]
    CO --> R
    CO --> DB[(SQLite hard state and data)]
    R --> DB
    R --> S[Deterministic state machine]
    S -->|Application transaction| DB
```

The future wiring in [node.py](../src/node.py) injects modules into the adapters and consensus; modules depend on [contracts.py](../src/contracts.py) and generated messages, not other concrete implementations. Consensus owns term, role, quorum decisions and follower catch-up scheduling. Replication owns durable local writes, reconciliation and ordered application. The state machine evaluates business rules using only the previous applied state and the command; the clock and monitor serve tracing and timeouts respectively.

## Election and replication safety

- Start as a follower. A new election persists an incremented term and self-vote before sending requests. Count distinct configured voters, including self. Vote at most once per term; re-grant to the same eligible candidate. Compare last-log term first, then index. On a valid higher term, persist it, clear the previous vote, and step down. Reject stale terms. The elected leader appends a current-term no-op.
- Restart an election timer at startup, on beginning a new election, on a granted vote, or on valid current-leader contact (including a prefix mismatch on a well-formed AppendEntries). See [Interfaces](INTERFACES.md) for reset eligibility. Suspicion is not proof of failure and never changes membership or promotes a node.
- Use 1-based log indexes and the empty sentinel `(index=0, term=0)`. Replace conflicting uncommitted suffixes only; re-delivery is idempotent and an empty heartbeat does not truncate. A positive append response requires durable storage and confirms only the request's matched prefix.
- A leader can advance commit by counting majority-confirmed replicas for an entry in its current term; preceding entries become committed with it. Followers advance only through the smaller of the leader's advertised commit and the request's matching index, never backwards. Rejected or stale responses provide no commit evidence.
- Preserve `last_applied <= commit_index <= last_log_index`. Persist commit before applying, and apply in index order. Auction changes, stored outcome, and applied index update atomically. A rejected command, duplicate, or no-op still advances application progress.
- Serialize term/role and log transitions, use independent database transactions and short locks, never block on the network while holding either type of lock, and revalidate term, role, and request context after each RPC completion.

```mermaid
sequenceDiagram
    participant A as Candidate
    participant B as Voter
    participant Q as Other voters
    A->>A: Timer expires; persist next term and self vote
    par Parallel vote requests
        A->>B: RequestVote with last log term and index
        B->>B: Check freshness and persist eligible vote
        B-->>A: Vote response
    and
        A->>Q: RequestVote
        Q-->>A: Vote responses
    end
    A->>A: Revalidate term and count distinct majority
    A->>A: Become leader and append current-term no-op
    A->>B: AppendEntries with no-op
```

## Bid and read journeys

```mermaid
sequenceDiagram
    participant C as Client
    participant A as Leader AuctionService
    participant L as Leader Consensus
    participant F as Followers
    participant S as Leader Replication
    C->>A: PlaceBid with stable request ID
    A->>L: submit typed command with deadline
    L->>S: Append entry durably
    L->>F: AppendEntries with prefix and bid
    F->>F: Validate prefix and persist entry
    F-->>L: Successful matching-prefix responses
    L->>S: Persist majority-confirmed commit and apply
    S-->>L: Stored outcome and original index
    L-->>A: Final ClientResult
    A-->>C: OK and applied snapshot
    L->>F: Subsequent AppendEntries advertises commit
```

The client sends its persisted profile UUID and current display name with a new bid and preserves both in retries. Applying an accepted bid updates the highest amount, bidder UUID, and display name in one transaction. A rejected bid leaves all three unchanged. A low bid produces `BID_TOO_LOW`; that result is persisted and returned on identical retries even if the auction later closes. Malformed input instead returns `INVALID_INPUT` without entering the log. See [Interfaces](INTERFACES.md) for outcome precedence and retry rules.

For each authoritative read, the leader commits a fresh current-term no-op proposed after the read arrived, waits until it has applied the barrier, then reads the auction and applied index in one transaction. A newer applied prefix is safe. A local leader flag or peer reachability is not proof of authority. An old leader cannot confirm a fresh barrier across a minority partition. The trade-off is quorum latency and log growth for each read; local diagnostic status is exempt and must not be treated as authoritative.

## Crash, partition and restart

If a leader crashes mid-write, a majority of the remaining members can elect a leader with an eligible log. A client retries the same payload and request ID after a redirect or timeout. Acknowledged writes survive within the stated failure model; a timed-out proposal may already have committed or may commit later. If the current leader is isolated, the majority side can make progress after electing a leader; the isolated leader may retain its role flag but cannot confirm new work. Without any majority, no authoritative writes or reads complete. After healing, earlier terms step down and follower logs converge through AppendEntries.

```mermaid
sequenceDiagram
    participant F as Restarting follower
    participant S as Follower SQLite
    participant L as Current leader
    F->>S: Load term, vote, log and durable commit progress
    F->>S: Apply committed but unapplied entries in order
    L->>F: AppendEntries with proposed prefix
    F-->>L: Reject if prefix does not match
    L->>L: Adjust nextIndex
    L->>F: AppendEntries with matching prefix and missing batch
    F->>S: Merge uncommitted suffix, then persist bounded commit
    F-->>L: Acknowledge matching prefix
    F->>S: Apply through durable commit
```

## Time, tracing and evidence

Record one JSON object per line. Mandatory on every event: `run_id`, globally unique `event_id`, RFC 3339 `timestamp_utc`, and `event_type`. Include `node_id` on node events and `client_id` on client events. Required category-specific fields:

| Category | Required in addition to common fields |
| --- | --- |
| Client attempt/response | `rpc_operation` (RPC name), `correlation_id`, `auction_id` for auction operations, `request_id` for mutations, and target node ID in `peer_id`. Responses include `result_code` (or transport status) and client-measured `latency_ms`. |
| Peer RPC send/receive | `correlation_id`, `peer_id`, `role`, `term`, `logical_clock`, RPC name and direction; append responses include success and confirmed index if present. |
| Election, commit, apply | `role`, `term`, `logical_clock`; append/commit/apply include `log_index`, `commit_index`, `last_applied`, and `request_id` / `auction_id` for mutations; apply includes the business `result_code` if applicable. |
| Failure detection/recovery | `role`, `term` and affected `peer_id` for peer events; record suspected/recovered transitions and applied/commit progress for catch-up. |
| Fault control and skew | `fault_type`, affected nodes/links, configured offset/delay/drop settings; record `simulated_wall_time` on skew-trial time/ordering events. |

For each `GetAuction` or `GetWinner` response, log the actual values returned, not just the result code. Include `auction_status`, `starting_price_lkr`, `highest_bid_lkr`, `highest_bidder_id`, and `highest_bidder_name` from the returned snapshot, and `snapshot_applied_index` from the response's `committed_log_index`. For a successful `GetWinner`, log `winner_id`, `winner_name`, and `winning_amount_lkr` from the snapshot. Log the full returned ID, not the shortened CLI label. Use JSON `null` for missing or inapplicable values, including an absent legacy name, no winning bid, no snapshot, or no returned index. Do not substitute protobuf defaults for absent fields or carry values forward from a previous response. Keep any snapshot and index actually returned with an authoritative non-OK result, such as `STILL_OPEN` or `NO_BIDS`. A transport failure has no returned application result code.

Use the observed snapshot and applied index to check reads against acknowledged mutations and to compare replica state at the same applied index. During a partition, use the attempt's target node and the fault timeline to distinguish what the minority returned from a successful retry to the majority. Log `GetNodeStatus` separately as local diagnostics; its `last_applied` is not an authoritative read index.

Use a fresh `correlation_id` for each outbound attempt (propagate it as gRPC metadata), `request_id` across mutation retries, `(term, log_index)` for entry identity, and term for grouping election traces. Record original proposal clock separately from the RPC send/receive clock. Tick before relevant sends, update on receive, and compare matched edges rather than inferring concurrency from Lamport timestamps. UTC and simulated wall time are for display only. Measure client latency, election duration and catch-up on one observer's monotonic clock; use a single fault controller's monotonic timeline for cross-node milestones. Do not subtract timestamps produced by different processes/hosts. Preserve raw JSONL traces and the run configuration.
