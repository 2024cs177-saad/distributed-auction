# Replication integration handover

Phase 2B storage and replication are verified locally at **499f6a2**. Shared protocol adoption, node startup, and the production auction paths are not complete. This is component evidence, not a claim of distributed auction readiness.

## Public interface and transaction guarantees

| Methods | Responsibility |
| --- | --- |
| `progress()`, `validated_progress()` | Read tail, commit, and applied watermarks in one snapshot. The validated read also checks index continuity through the observed tail and raises `StorageError` on damage; it does not audit historical payloads. |
| `term_at()`, `entries_from()`, `matches_prefix()` | Read terms or detached entries, or check the requested prefix. A successful read is not a reservation for a later write. |
| `append_local()`, `merge_entries()` | Store a local entry or reconcile a batch durably without advancing commitment. Protect committed entries and reject same-term content conflicts. |
| `reconcile_follower()` | Atomically reconcile and advance commitment to `max(existing_commit, min(leader_commit, match_index))` when a write is required. A satisfied empty heartbeat uses one read snapshot and no writer. An advancing heartbeat revalidates in the writer transaction. |
| `advance_commit()` | Advance a caller-authorized watermark, including leader-side quorum commitment. An already-satisfied target uses a read only. |
| `apply_committed()` | Apply in order through a fixed durable target. Each entry's auction changes, request mapping, result, and applied watermark commit together. A failed entry rolls back without undoing earlier commits. |
| `result_at()`, `auction_snapshot()`, `recorded_request()` | Read local applied outcomes and snapshots; they do not establish read authority. An exact request retry preserves the original typed request and outcome without repeating its effect. |

See the [shared contract](INTERFACES.md#replication--saad-called-by-consensus-startup-recovery-and-auction-adapter), [transaction details](REPLICATION.md#7-transaction-boundaries), and [request identity rules](REPLICATION.md#10-local-reads-and-request-identity).

## Runtime integration sequence

1. Give each node one writable database path or volume and one consensus and application owner. Reopen the existing file, restore durable term and vote, and use one facade with the node's state machine. Do not recreate a missing or invalid database during restart.
2. Read `validated_progress()`, pass its durable `commit_index` to `apply_committed()`, and verify that `last_applied` reached that startup target. Reopen and construction do not replay. Keep client traffic gated on startup failure; serving authoritative auction requests also requires normal consensus authority. Do not apply or trim the uncommitted suffix during recovery.
3. Use `validated_progress()` before campaigning and again before promotion, under serialized ownership. Do not substitute it for payload-aware corruption recovery or fall back to ordinary progress on failure.
4. Validate leader and term, then use `reconcile_follower()` for follower AppendEntries. Reply with `MergeResult.match_index` only after required persistence. On a match, read durable `progress()` separately: reserve a worker when `commit_index` exceeds `last_applied`, even if the request did not advance commitment. Start it outside the consensus lock. If that read fails, fail the RPC without a positive acknowledgement; preceding reconciliation may already be durable. Retry or recovery must discover the backlog.
5. Keep application separate and leader-side quorum commitment on `advance_commit()`. Stop admission and drain workers before another runtime takes ownership. SQLite serializes transactions but does not enforce runtime ownership; true writes can still block on the writer.

## Local performance

Windows 11 build 26300, Intel x64 (8 logical CPUs), Python 3.12.14, SQLite 3.53.1, temporary files on `C:`.

Each cell is **median / p95 / maximum in ms**. P95 is the nearest-rank observation. Each size used an independent file-backed database, 25 measured samples per operation plus one warm-up, serial calls, and WAL with FULL synchronization. Initial population, request setup, assertions, and suffix cleanup were excluded from timing; connection setup inside the API call was included. Logs began with 209 scripted mutations and the remainder were NoOps. Duplicate and append batches used NoOps; append samples reset the uncommitted tail after each sample. Application samples applied eight scripted bid mutations per call. No network, competing writer, or container was timed.

| Operation | 1,000 | 10,000 | 100,000 |
| --- | ---: | ---: | ---: |
| `progress()` | 4.103/5.990/6.652 | 5.654/7.798/8.728 | 3.943/5.381/5.636 |
| `validated_progress()` | 5.165/7.704/8.023 | 5.428/7.021/8.257 | 10.692/14.047/15.393 |
| `matches_prefix()` at tail | 3.669/6.641/6.799 | 5.996/8.641/9.432 | 10.465/21.940/31.954 |
| Satisfied empty heartbeat | 6.966/8.989/9.224 | 6.585/9.256/10.459 | 11.262/25.345/43.344 |
| Satisfied `advance_commit()` | 4.084/7.744/10.024 | 3.614/6.149/6.402 | 9.678/15.069/16.660 |
| Genuine `advance_commit()` | 15.947/18.436/23.028 | 10.670/12.454/12.459 | 12.512/14.683/15.115 |
| Duplicate reconciliation (16) | 6.516/10.603/13.557 | 9.128/12.467/12.483 | 14.014/19.760/20.428 |
| Sequential append reconciliation (1) | 10.976/15.780/18.889 | 14.287/20.288/22.963 | 27.706/35.838/41.834 |
| Batch append reconciliation (16) | 12.763/41.913/45.006 | 11.307/15.487/16.459 | 22.824/36.633/37.239 |
| Ordered application (8 mutations) | 163.876/227.169/239.336 | 142.960/211.823/292.382 | 126.118/188.519/250.424 |
| `auction_snapshot()` | 5.383/9.585/11.165 | 5.766/7.672/7.815 | 9.380/18.241/33.385 |
| `recorded_request()` | 5.995/10.580/11.926 | 4.050/6.332/8.093 | 3.578/7.113/7.516 |

Aggregate rates at 1k / 10k / 100k: genuine commit **63 / 96 / 81 advances/s**; duplicate reconciliation **2,325 / 1,823 / 1,125 checked entries/s**; sequential append **86 / 69 / 38 entries/s**; batch append **1,015 / 1,466 / 643 entries/s**; application **47 / 51 / 57 entries/s**.

The prefix count uses the integer primary key but still visits the matched rows. At 100k, that work is visible in validated progress, prefix matching, and heartbeat timings. Ordinary progress does not scan the log. These measurements are a local coursework baseline, not an RPC budget, performance assertion, or deployment benchmark.

## Verification and known limits

| Snapshot | Result |
| --- | --- |
| Replication branch 499f6a2 | 493 full-suite passes; 351 focused passes. |
| 499f6a2 + consensus 970f858 | 989 passed, 1 failed. |
| 499f6a2 + dev df24aee | 751 passed, 1 failed. |

Both combined failures are the consensus fake signature test: FakeReplication lacks `validated_progress()` and `reconcile_follower()`. Its derived fakes and the partial StorageLog test adapter also lack them. Consensus 970f858 still uses ordinary progress for campaigning and promotion and still uses separate follower reconciliation and commitment. Its post-atomic scheduling-read failure path is therefore not implemented, not a passing integration test. The existing path left a merge durable but uncommitted after an injected progress-read failure; retry completed it.

The real-SQLite probe verified backlog scheduling, a satisfied heartbeat during background application, and a commit bounded by the request match. An advancing heartbeat still blocked an unrelated read-only vote for about 359 ms. Current consensus tests cover request deadlines, but that does not bound SQLite wait under the consensus lock. Runtime startup and one-owner enforcement are not implemented in the reviewed node module.

The local tests cover coherent concurrent reads, monotonic commitment, duplicate requests, writer contention, committed-prefix protection, rollback and reopen after failed reconciliation, interrupted application, and restart-safe replay. In a separate probe, four concurrent zero-wait heartbeats passed while application held the writer; four overlapping duplicates matched through index 2 and application callbacks ran only once per index. Startup checks structural consistency but does not repair corruption, audit all historical outcomes, or establish cluster safety.

Run from the repository root using the existing environment:

```powershell
.\.venv\Scripts\python.exe -B -m pytest -p no:cacheprovider -q
.\.venv\Scripts\python.exe -B -m pytest -p no:cacheprovider -q tests/contracts/test_contracts.py tests/unit/test_replication.py tests/unit/test_replication_progress.py tests/unit/test_raft_log_storage.py tests/unit/test_application_transactions.py tests/unit/test_request_storage.py tests/integration/test_storage_concurrency.py tests/integration/test_storage_recovery.py
```

For cross-branch verification, use an isolated snapshot, generate protobufs there, and record the exact branch tips and all test failures. Do not remove the fake conformance check to make the combined suite green.

## Remaining work by owner

- **Saad:** Phase 2B storage, replication, shared contract, and local recovery verification are complete. The production state machine and AuctionService remain placeholders; use the supplied transaction for rules and deduplication, and integrate authoritative read barriers.
- **Zayyan:** Adapt fakes and the test adapter, adopt the two shared methods and schedule application from durable watermarks, bound consensus lock waits on required writes, and implement node startup/replay, readiness, and shutdown with one owner. Submit, read-barrier, and empty-heartbeat work already exists in 970f858; it needs integration, not reimplementation.
- **Dishan:** The configuration loader, monitor, fault wrapper, and Docker scaffolding exist on the available integration refs. Coordinate per-node volumes, endpoint conversion and timeout configuration with node wiring; verify real deployment, failure, and restart schedules. No deployed recovery has been verified.
- **Hashim:** The bidder identity and request identity contracts exist. The reviewed clock, CLI, and workload runner are still placeholders. Implement and integrate them, including persistent bidder UUIDs and stable request identities across retries.
