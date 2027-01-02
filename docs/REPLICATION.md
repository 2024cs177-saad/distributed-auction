# SQLite replication core

## 1. Purpose and ownership

[SQLiteReplication](../src/replication.py) implements the [Replication protocol](../src/contracts.py). Inject a validated [SQLiteStorage](../src/storage.py) and a [StateMachine](../src/contracts.py). The facade does not open or create a database, replay on construction, send RPCs, elect a leader, calculate a quorum, or implement auction rules.

Saad owns local reconciliation, application, and reads. Storage owns SQLite transactions and durable invariants. The state machine stages deterministic auction decisions through the supplied `AuctionTransaction`. Zayyan owns consensus decisions, peer coordination, and node wiring; the consensus caller authorizes commitment. See [team responsibilities](TEAM_RESPONSIBILITIES.md) and [SQLite storage architecture](STORAGE.md).

## 2. Architecture

```mermaid
flowchart LR
    C["Consensus caller: authorizes commitment"] --> R["SQLiteReplication: local facade"]
    R --> S["SQLiteStorage: read and write transactions"]
    S --> D[("Raft log, progress, auctions, requests, results")]
    S --> M["Injected StateMachine.apply"]
    M --> T["AuctionTransaction: staged access"]
    T --> S
```

The facade and storage path are implemented and tested with scripted state machines. The consensus arrow represents the intended caller boundary, not proof of an operational cluster. Production auction rules, deployment wiring, and recovery orchestration are not established by this component.

```mermaid
sequenceDiagram
    participant R as SQLiteReplication
    participant S as SQLiteStorage
    participant M as StateMachine
    participant D as SQLite
    R->>S: Apply next committed entry
    S->>D: BEGIN IMMEDIATE and select next index
    S->>M: Apply entry with scoped AuctionTransaction
    M-->>S: Stage auction and outcome as applicable
    S->>D: Persist outcome and last_applied with staged writes
    S->>D: COMMIT
    S-->>R: Applied entry or error
    R->>S: Read durable progress before continuing
```

## 3. Protocol

Signatures omit `self`. `cluster` and `auction` are the generated protobuf modules. Indexes, terms, and other durable counters must fit in signed SQLite integers. Unless stated otherwise, invalid arguments raise `ValueError` and detected durable-state or SQLite failures propagate as `StorageError`. Reads do not change the database.

| Signature | Behavior and guarantees |
| --- | --- |
| `progress() -> LogProgress` | Read tail index and term, commit, and applied watermarks from one snapshot without scanning for gaps; invalid persisted progress fails. |
| `validated_progress() -> LogProgress` | Also verify index continuity through the observed tail in that snapshot. Propagate `StorageError` without falling back to `progress()`. |
| `term_at(index: int) -> int \| None` | Nonnegative index. Return zero at the sentinel, the stored term at a real entry, or `None` for an absent row. This point lookup is not a continuity check. |
| `entries_from(index: int, *, limit: int) -> tuple[cluster.LogEntry, ...]` | Positive start and limit. Return detached, ordered entries up to the limit, or empty beyond the tail; fail on a detected gap or invalid decoded entry. |
| `append_local(entry: cluster.LogEntry) -> None` | Validate the entry and append at exactly the next index with a nondecreasing term. Return after durable commit; do not advance either watermark. |
| `matches_prefix(index: int, term: int) -> bool` | Match the empty sentinel or a predecessor with the requested term and a contiguous index prefix. Return false on ordinary absence or mismatch; raise on detected corruption. Makes no reservation. |
| `merge_entries(prev_index: int, prev_term: int, entries: Sequence[cluster.LogEntry]) -> MergeResult` | Validate the entire batch, then reconcile in one writer transaction. Return a negative match without writes for a valid mismatching predecessor; return a positive match only after commit. Never changes commitment or application. |
| `reconcile_follower(prev_index: int, prev_term: int, entries: Sequence[cluster.LogEntry], leader_commit: int) -> MergeResult` | Reconcile and advance bounded commitment atomically when a write is needed. A satisfied empty heartbeat is read-only. Return the request match, not the commit watermark; never apply entries. |
| `advance_commit(through_index: int) -> None` | Accept a nonnegative, consensus-authorized target within the tail. Persist increases; valid lower or equal targets are no-ops. Does not apply entries. |
| `apply_committed(through_index: int) -> None` | Accept a nonnegative target at or below durable commitment. Apply through that target in order, one transaction per entry; lower or equal targets are no-ops. Earlier commits survive a later failure. |
| `result_at(index: int) -> auction.ClientResult \| None` | Positive index. Read a detached applied outcome, or `None` above `last_applied` or for an applied NoOp without a result. A missing applied log row or missing applied mutation result raises `StorageError`; retries keep their original outcome index. |
| `auction_snapshot(auction_id: str) -> AuctionSnapshot` | Validate the ID and read a detached auction or `None` with the actual applied watermark, in one snapshot. Does not establish read authority. |
| `recorded_request(request_id: str) -> RecordedRequest \| None` | Validate the ID and read the detached first applied typed command and result. Return `None` for an unknown ID; fail on broken mappings, results, or applied visibility. |

## 4. Replication progress

`0 <= last_applied <= commit_index <= last_log_index`. Append means durable log storage. Commit records what consensus has authorized, not what the state machine has already executed. Apply updates local state and records the outcome, which reads can then retrieve.

| Index | Term | Command | Committed? | Applied? |
| --- | --- | --- | --- | --- |
| 1 | 1 | Open laptop auction at LKR 50,000 | Yes | Yes |
| 2 | 1 | Accept LKR 60,000 bid | Yes | Yes |
| 3 | 2 | Bid LKR 70,000, outcome not yet applied | Yes | No |
| 4 | 2 | Close the auction | No | No |

The snapshot here shows LKR 60,000 at applied index 2. The separately observable tail and commitment are 4 and 3.

## 5. Prefix matching

`(0, 0)` matches the empty predecessor even on a nonempty log, without scanning any indexes. Mixed-zero pairs, booleans, negative or non-integer counters, and values above `2**63 - 1` fail. A present index with the wrong term or an absent predecessor beyond the tail returns false without certifying continuity. A missing positive predecessor with a later row raises `StorageError`.

Finding the requested term at index N does not prove that rows 1 through N all exist. A matching positive predecessor also requires an indexed count over that range. Fewer than N rows raises `StorageError`. The range scan is linear in the number of visited rows after the index seek, including on matching heartbeats, but never decodes command payloads. It proves index continuity, not the validity of all historical terms, payloads or application records.

The standalone check uses one read snapshot and can become stale immediately. Reconciliation repeats the check in its writer transaction. A gap beyond the requested range is not certified by either operation.

`validated_progress()` returns the same `LogProgress` as a healthy ordinary read, but SQLite counts indexes through the observed tail within the same storage snapshot. The count is linear in the rows visited, skips an empty log, and does not decode payloads or check historical terms or application records. Consensus adoption is pending: use the checked read before campaigning and again before promotion under serialized node ownership. The snapshot is not a reservation and does not replace reconciliation's bounded prefix check.

## 6. Atomic follower log reconciliation

`merge_entries()` validates the predecessor counters and the **entire** incoming batch before returning an ordinary mismatch. It reuses storage's structural checks through `_RaftLog._sequential_rows()`. Within the writer transaction, `_merge_scoped()` checks predecessor continuity, reads just the overlap, skips exact matches, and checks all overlapping entries for gaps, content disagreements or committed conflicts before writing. It appends missing entries or atomically replaces the suffix from the first uncommitted term conflict. A heartbeat or short matching batch does not trim an extra local suffix.

At the same index and term, duplicate equality compares the original logical clock, command kind, and complete inner protobuf value, including optional field presence and retained unknown inner fields. Unknown fields on the outer `LogEntry` are ignored because they are not persisted. This is not the same as auction request identity. Entries and batches must not be mutated by callers while the call is active. Returned messages are reconstructed from storage.

A positive result reports `match_index = prev_index + len(entries)`, not the local tail. The checked predecessor range and the contiguous incoming positions matched or written together establish that prefix without a second count. For an empty batch it reports the predecessor, including zero. A detected gap is not repaired or converted to an ordinary mismatch. Detected corruption reaches consensus as `StorageError`; suspension and recovery remain consensus responsibilities. A failed statement or COMMIT is not a successful merge; the result is returned after the outer scope exits successfully.

Examples use `index/term`; assume the auction opens at index 1 and the requested predecessor is `1/1`.

| Local before | Incoming after predecessor | Durable result |
| --- | --- | --- |
| `1/1 Open` | `2/1 Bid 60,000` | Append bid; match 2. |
| `1/1 Open; 2/1 Bid 60,000; 3/1 Close` | Exact copy of `2/1 Bid 60,000` | No rewrite or deletion; match 2, tail 3. |
| `1/1 Open; 2/1 Bid 60,000; 3/1 Close`, commit 1 | `2/2 Bid 70,000` | Replace indexes 2 onward with the new bid; match 2. |
| Same prior log, commit 2 | `2/2 Bid 70,000` | `StorageError`; log and watermarks unchanged. |
| `1/1 Open; 2/1 Bid 60,000; 3/1 Close` | Empty heartbeat | No write; match 1, tail 3. |

`reconcile_follower()` validates the request and, when it needs a writer, reuses the scoped merge and commit operations in one transaction. A mismatch leaves both log and progress unchanged. A match advances commitment to `max(existing_commit, min(leader_commit, request_match_index))`. A write-path acknowledgement is returned only after the outer commit. If merge, advancement, or COMMIT fails, the log changes and watermark roll back together. A retry can reconcile again; after a successful commit, reopening preserves both the log and watermark. Application remains separate and resumes from durable `last_applied`.

An empty batch checks the prefix and progress in a single read snapshot. A mismatch or a match whose bounded commitment is already satisfied needs no writer. When an empty heartbeat must advance commitment, it ends the read and repeats the match and progress checks under the writer lock. The read-only result certifies that snapshot; it does not reserve the uncommitted suffix.

## 7. Transaction boundaries

| Operation | SQLite boundary |
| --- | --- |
| Progress and auction/request/result reads | One read transaction per call; the auction and its watermark come from the same snapshot. |
| Validated progress | One read transaction for the tail, both watermarks, and continuity through that tail. |
| Term lookup / entry batch | One statement per call; neither checks historical prefix continuity. |
| Standalone prefix check | One read transaction for the predecessor and its continuity checks; it cannot authorize a later write. |
| Local append / merge | A writer transaction per call; suffix deletion and replacement commit together. |
| Follower reconciliation | A read-only snapshot for an empty mismatch or satisfied heartbeat; otherwise one writer transaction for reconciliation and bounded commitment. |
| Commit advancement | A separate writer transaction with tail validation and monotonic update. |
| Ordered application | One writer transaction per entry. Auction changes, request mapping, outcome, and applied watermark commit together where applicable. |

`merge_entries()` and `advance_commit()` are **separate public operations**. A successful merge is durable, but does not by itself complete follower commitment or authorize an RPC acknowledgement when other required writes have failed.

## 8. Ordered application

`apply_committed()` validates the fixed target before applying anything. It rereads durable progress after each entry and stops at the target, even if more entries become committed meanwhile. A zero or already applied target is a no-op; above-commit targets are errors, not silently clamped. An accepted or rejected mutation records its outcome. A NoOp advances progress without a client result. A storage callback or COMMIT error propagates; stalled progress fails instead of looping.

If index 3 commits and index 4 fails, the changes from index 3 survive and the staged changes at index 4 roll back. Reopening leaves `last_applied = 3`; a caller can retry from index 4. Construction does not trigger automatic replay.

For [startup recovery](STORAGE.md#11-crash-recovery), reopen the existing database and restore hard state before starting runtime workers. Use the same facade for startup and runtime: read `validated_progress()`, call `apply_committed(progress.commit_index)` with that fixed durable target, then check that application reached it before permitting client traffic. An empty or already applied log needs no callback. A gap, invalid watermark, or application failure must not be treated as successful startup. A restart skips already durable effects, and a later exact request retry uses the persisted original outcome. Startup orchestration and the decision to serve authoritative requests belong to runtime integration.

## 9. Concurrency and synchronization

The dedicated application lock covers progress validation and the entire application loop on **one facade instance**. Other facade operations do not acquire it. SQLite serializes individual writers, but the storage primitive that selects the next committed entry has no request-specific upper bound. Two facades, two processes, or a direct storage applicator can therefore defeat the bounded-call guarantee even if they share the same database.

Use one application owner and one shared facade per node database for both startup and runtime. Serialize consensus-authorized log changes with their validating consensus decisions. Callbacks must use the supplied transaction only; do not reenter the facade, open a separate write transaction, wait on consensus, or perform network I/O.

## 10. Local reads and request identity

The [shared command contract](INTERFACES.md#auction-commands-results-and-retries) defines request identity by command type and declared payload fields, including optional bidder-name presence, not log metadata or unknown protobuf fields. The state machine classifies original requests, exact retries and conflicts; storage checks the recorded relationships. An applied rejection is a durable outcome, not a persistence failure.

| Applied index | Request | Per-index result |
| --- | --- | --- |
| 2 | `bid-1`, LKR 60,000, bidder Bob | Original success at index 2 |
| 3 | Exact retry of `bid-1` | Original success, still with index 2 |
| 4 | `bid-1`, changed amount LKR 65,000 | `ID_CONFLICT` at index 4 |

`recorded_request("bid-1")` always returns the first applied typed command and result in this history. Unapplied originals are not public. Modifying a returned result, command, or auction cannot change persisted state. A missing auction still carries the real applied watermark. A local snapshot is coherent but may be stale; authoritative reads need the consensus read barrier and a snapshot at or beyond its index.

## 11. Error handling

| Situation | Actual behavior |
| --- | --- |
| Invalid counters, mixed-zero sentinel, malformed batch or command | `ValueError` before mutation; bad batch input takes precedence over a prefix mismatch. |
| Invalid identifier | `TypeError` for non-string; `ValueError` for blank or NUL-prefixed ID. |
| Ordinary predecessor mismatch | Negative match with no match index; no log change. |
| Committed term conflict or different persisted content at same index and term | `StorageError` at the facade; no replacement. |
| Missing next committed entry, detected log gap, invalid progress | `StorageError`; do not accept corruption as ordinary absence. Read methods are not database-wide integrity scans. |
| SQLite failure or failed COMMIT | `StorageError`, normally chained to the SQLite exception; do not acknowledge the failed operation. |
| State-machine callback failure | Propagates; the current entry rolls back without discarding earlier transactions. |
| Broken request mapping, missing linked outcome, or original beyond `last_applied` | `StorageError`; not an unknown request. |

## 12. Tests and verification

See the [Phase 2B integration handover](REPLICATION_HANDOVER.md) for the final local verification, benchmark results, and cross-branch blockers.

[Facade tests](../tests/unit/test_replication.py) exercise match and retry semantics, write rollback, bounded application, reopen/resume, one-facade synchronization, detached reads, and error propagation. [Recovery tests](../tests/integration/test_storage_recovery.py) exercise process exit and restart; [concurrency tests](../tests/integration/test_storage_concurrency.py) exercise SQLite-backed writers and snapshots. [Contract tests](../tests/contracts/test_contracts.py) cover shared types and protobufs. See the [test plan](TEST_PLAN.md) for network scenarios, which are different from component evidence.

From the repository root with the existing Windows virtual environment:

```powershell
.\.venv\Scripts\python.exe -B -m pytest tests/unit/test_replication.py -p no:cacheprovider -q
.\.venv\Scripts\python.exe -B -m pytest tests/integration/test_storage_recovery.py tests/integration/test_storage_concurrency.py -p no:cacheprovider -q
.\.venv\Scripts\python.exe -B -m pytest -p no:cacheprovider -q
```

## 13. Future integration requirements

**Integrity and validation.** The current `StorageError` type covers temporary SQLite failures and detected logical inconsistency. SQLite causes are useful for diagnostics but do not classify every integrity failure. Startup validates schema, SQLite and foreign-key integrity, required progress and hard state, and log continuity; it is not a persistent quarantine marker or exhaustive application-history audit. Coordinate fail-closed behavior after confirmed damage and validate before resuming. Consider a supported structural entry validator so peer input is checked before term or timer effects. It should share limits, sentinel rules, contiguous indexes, nondecreasing terms, selected command and empty-NoOp semantics without moving auction business validation into replication. Retain optional fields and unknown-field behavior at the correct protobuf level.

`result_at()` checks the requested index against the applied watermark in one SQLite snapshot. An absent log row at or below that watermark is an error, even if its outcome row remains. Lookups above the watermark do not check log continuity. Startup continuity validation checks the entire log on reopening, but neither check suspends a running node after detecting corruption.

**Follower commitment and scheduling.** Consensus does not use the shared `reconcile_follower()` operation yet. Keep leader and term validation in consensus. Use `MergeResult.match_index` for the reply, then use separate durable `progress()` for application scheduling: reserve a worker when `commit_index > last_applied`, including backlog from earlier requests. Do not derive the worker target from the match index. If the progress read fails, fail the RPC with a storage error; the successful reconciliation is not rolled back. Retransmission or recovery can discover the durable backlog. Leader-side quorum commitment continues to use standalone `advance_commit()`.

Separate merge and commit calls still require exclusive ownership across the gap. The combined writer prevents substitution between reconciliation and commitment, but it does not fence independent runtime owners or prevent a later authorized replacement of entries that are still uncommitted. Necessary writes can still wait for SQLite; consensus must address the lock duration separately.

**Wiring.** The production state machine, authoritative read barriers, and startup orchestration are separate work. Wire one facade per node, reopen the existing database, restore hard state, and resume application from its durable watermark. Consensus and storage owners must agree on validation, integrity-failure handling, and the follower transaction boundary before claiming distributed correctness.
