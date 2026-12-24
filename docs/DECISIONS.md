# Architectural decisions

| Choice | Why it fits | Cost or limit |
| --- | --- | --- |
| Replicated client-server over peer-to-peer | Clients do not participate in consensus; a leader assigns one order to conflicting bids. | Requires leader discovery and redirects; a leader can be a bottleneck. |
| Raft-style consensus over Bully election | Elects using majorities and log freshness and defines write commitment; choosing a high-ID process alone does neither. | More state, durable metadata and handling of delayed responses. |
| Raft over two-phase commit | Replicates a durable ordered history under one logical service. Classical two-phase commit solves an atomic decision across participants and may block on coordinator failure; it does not supply an elected log leader. | Majority is required for new authoritative decisions. |
| Consistency over availability in a partition (CP) | A minority cannot confirm a bid, close, or authoritative read that conflicts with the majority. | Minority clients may time out; local status can still be read. Availability on the majority also requires eventual reasonable timing and healthy storage. |
| Unary gRPC/protobuf over REST/JSON | Explicit wire types and presence, generated stubs and deadlines for both public and peer RPCs. | Extra generation step and less convenient human inspection. |
| SQLite per node over shared database | Acknowledgements represent independent durable copies; individual crash, restart and catch-up can be observed. | Requires transactions and reconciliation; an acknowledged node disk is assumed to survive ordinary process crashes. |
| Lamport time over physical time for causal tracing | Correlates causal edges despite UTC skew. Only committed log order decides auction outcomes. | Logical timestamps cannot identify every concurrent event or measure elapsed time. |
| Fixed three or five replicas | Quorums of two and three tolerate loss of one or two nodes respectively, assuming healthy remaining peers. | Five requires more processes, messages and disk copies. |
| Applied current-term read barrier over an unvalidated local read | An isolated former leader cannot confirm a fresh barrier; snapshot comes from an atomic applied prefix. | Each read adds a consensus round and log/disk growth. No leases or read-index optimizations in this baseline. |

## Integration decisions

- Reuse protobuf payload and response classes across the adapters and their in-process protocols. The frozen wrapper types carry local metadata; they do not make protobuf objects immutable.
- Zayyan owns the gRPC peer transport; Dishandanth owns its fault-aware wrapper, allowing both modules to evolve separately. Existing standalone heartbeat work remains separate until Dishandanth adapts it to the integrated `AppendEntries` path.
- Keep a durable commit watermark distinct from applied progress. Crash recovery only replays through that watermark; an uncommitted local tail is never treated as decided.
- Final retries return the original result (including its original index and snapshot). An old leader's dedup cache alone cannot authorize a reply; the initial design can log each retry and deduplicate during ordered application.
- Expose signed int64 for LKR amounts and unsigned wire counters. For SQLite INTEGER-backed counters, use the shared interoperable range through `2**63 - 1` and reject invalid incoming durable values rather than wrapping. A counter overflow or storage inconsistency is a fault, not an auction outcome.
- Assume trusted peers, crash/recovery and message faults, not Byzantine behavior or exposed public endpoints. No authentication, payments, automatic deadlines, dynamic membership, or snapshot compaction in this initial foundation.
