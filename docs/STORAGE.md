# SQLite storage architecture

This guide describes the storage layer and its role in Phase 2B replication. [The implementation](../src/storage.py) and [the shared interfaces](INTERFACES.md) are the primary references.

## 1. Storage overview

Every node has its own SQLite database so its term, vote, log and applied state survive a process restart independently. SQLite provides **local** durability and atomicity; it does not send log entries or establish a quorum. The node that owns the file is responsible for opening it using its configured path.

```mermaid
flowchart LR
    Client["Auction service (planned)"] -.-> Consensus["Consensus coordination (planned)"]
    Client -.-> Rep["Replication facade and read checks (planned)"]
    Consensus -.->|Persist term and vote| Store["SQLiteStorage (implemented)"]
    Consensus -.->|Authorize commitment| Rep
    Rep -.->|Reconcile, record commit, apply or read| Store
    Store -->|Local transactions| DB[("One SQLite database per node")]
    Store -.->|StateMachine.apply with AuctionTransaction| Machine["Production state machine (planned)"]
```

The [replication facade](../src/replication.py) is implemented and invokes a `StateMachine` inside the storage transaction. Tests supply scripted callbacks; the [production state machine](../src/state_machine.py) and [auction service adapter](../src/auction_service.py) remain placeholders. See the [integration handover](REPLICATION_HANDOVER.md) for verified behavior and remaining work.

## 2. Database schema

All six tables are `STRICT`. All columns below are non-null unless marked nullable, including the primary keys. The table lists show the SQLite checks; the last column identifies additional Python rules.

| Table and purpose | Columns and keys | SQL constraints | Python validation and use |
| --- | --- | --- | --- |
| `hard_state`: durable election state | `id INTEGER` PK; `current_term INTEGER` defaults to `0`; `voted_for TEXT` nullable | `id = 1`; term is nonnegative; a non-null vote requires a positive term and nonempty text | The singleton must exist. Terms cannot regress; a cast vote cannot change or be cleared in the same term. A candidate ID cannot be blank. |
| `raft_log`: ordered typed commands | `log_index INTEGER` PK; `term INTEGER`; `logical_clock INTEGER`; `command_type TEXT`; `command_payload BLOB` | Index and term are positive; clock is nonnegative; type is `create`, `bid`, `close`, or `no_op` | Inserts enforce contiguous indexes and nondecreasing terms. Stored command bytes are validated on read; a NoOp has an empty BLOB. |
| `replication_progress`: two durable watermarks | `id INTEGER` PK; `commit_index INTEGER` and `last_applied INTEGER`, both default to `0` | `id = 1`; `0 <= last_applied <= commit_index` | The singleton must exist and the commit index cannot exceed the actual log tail. Only application advances `last_applied`. |
| `auctions`: current applied auction state | `auction_id TEXT` PK; `item_name TEXT`; `starting_price_lkr INTEGER`; `status TEXT`; `highest_bid_lkr INTEGER`, `highest_bidder_id TEXT`, `highest_bidder_name TEXT` all nullable | Nonempty ID and item; positive starting price; status `OPEN` or `CLOSED`. Highest-bid fields are either all NULL, or all present with the amount at least the starting price, a full hyphenated hexadecimal UUID, and a name nonblank after trimming ASCII whitespace. | Reads and writes validate the shape, including nonblank Unicode text and a parseable UUID. The row does not decide whether a new bid beats the current bid. |
| `processed_requests`: first outcome lookup | `request_id TEXT` PK; `original_log_index INTEGER` UNIQUE, FK → `raft_log(log_index)` | Nonempty ID; FK has `ON DELETE RESTRICT` | The referenced mutation must have the exact request ID and a valid original result. The first mapping is never overwritten. |
| `applied_results`: response for each applied mutation | `log_index INTEGER` PK, FK → `raft_log(log_index)`; `result_payload BLOB` | FK has `ON DELETE RESTRICT` | BLOB holds a valid completed [ClientResult](../proto/auction.proto), not a transient error or NoOp. It cannot be replaced. |

Initial metadata rows are `hard_state = (1, 0, NULL)` and `replication_progress = (1, 0, 0)`; the other four tables start empty.

## 3. Entity relationships

```mermaid
erDiagram
    hard_state {
        INTEGER id PK
        INTEGER current_term
        TEXT voted_for
    }
    raft_log {
        INTEGER log_index PK
        INTEGER term
        INTEGER logical_clock
        TEXT command_type
        BLOB command_payload
    }
    replication_progress {
        INTEGER id PK
        INTEGER commit_index
        INTEGER last_applied
    }
    auctions {
        TEXT auction_id PK
        TEXT item_name
        INTEGER starting_price_lkr
        TEXT status
        INTEGER highest_bid_lkr
        TEXT highest_bidder_id
        TEXT highest_bidder_name
    }
    processed_requests {
        TEXT request_id PK
        INTEGER original_log_index FK, UK
    }
    applied_results {
        INTEGER log_index PK, FK
        BLOB result_payload
    }
    raft_log ||..o| processed_requests : "original log entry"
    raft_log ||--o| applied_results : "result at log index"
```

The edges are the only direct foreign keys. The requirement that an original request also has a result at its original index is enforced by application storage code, not another foreign key. The two singleton rows hold node-wide state, not one row per term or entry. There is no users table: bidder UUIDs come from client profiles, and display names need not be unique. Original commands are reconstructed from the log to avoid storing a second copy in the request index.

## 4. SQLite lifecycle

Use `SQLiteStorage.create()` for a new node database and `SQLiteStorage.open()` to restart with an existing database. Direct construction only validates path and timeout configuration; database operations raise `StorageError` until a factory has successfully provisioned or validated an instance.

- **Provisioning:** `SQLiteStorage.create()` creates parent directories as needed and reserves a new file exclusively. It enables WAL, then initializes the six tables, singleton rows and `user_version = 1` in one write transaction. It never overwrites a file. A failed initialization can leave an uninitialized file; normal reopening does not repair it.
- **Restart:** `SQLiteStorage.open()` uses `mode=rw` so a missing path fails instead of creating a new term-zero voter. It verifies WAL, schema version, required STRICT tables, `integrity_check`, `foreign_key_check`, hard state, progress, and log continuity. It does not replay entries. It does not decode the entire log or audit every request on open; those relationships are validated when accessed.
- **Connections:** The instance stores configuration, not a live connection. Each operation uses a short-lived, thread-owned connection and closes it on exit. Each connection sets `synchronous=FULL` and enables and checks `foreign_keys=ON`. The lock timeout is configurable in seconds (default 5; zero means fail immediately on contention), not a network deadline. Transactions start explicitly.
- **Compatibility:** SQLite 3.37.0 or later is required for STRICT. SQLite INTEGER is signed 64-bit; persisted nonnegative counters cannot exceed `2**63 - 1` even where the wire type is `uint64`. Use distinct database paths or volumes, as in the [three-node](../configs/cluster-3.example.json) and [five-node](../configs/cluster-5.example.json) examples. Keep a node's database and its applicable WAL files under SQLite's normal ownership.

## 5. Persistent hard state

`current_term` is the latest persisted election term; `voted_for` is the candidate ID or NULL. Reads return the pair together. Saves acquire the writer lock before reading the current pair and update both fields atomically. A higher term can start with or without a vote, and saving the same vote again is safe.

For example, after persisting term 4 and a vote for `n2`, a restart still returns `(4, "n2")`. The storage API refuses a vote for `n3` in term 4 or a return to term 3; a valid term-5 update can be saved. Consensus decides membership, log freshness, and vote eligibility. It must persist the transition successfully **before** acknowledging a granted vote.

## 6. Raft log storage

The log stores the index, election term, and original logical timestamp as separate integer columns. The active [LogEntry](../proto/cluster.proto) command supplies the type; its inner protobuf message supplies the BLOB. The entire LogEntry is not serialized into the BLOB. Reads reconstruct a detached entry, including optional fields and an explicitly selected empty NoOp. Logical clocks are not used to choose the log order.

An empty log has tail `(index=0, term=0)`; `term_at(0)` returns `0` without storing a row. Appends start at 1 or immediately after the current tail, never overwrite, and can insert a batch atomically. Suffix replacement or explicit truncation can remove only indexes **above** the current persisted commit watermark. Empty append batches do not truncate, and replacement requires a nonempty batch.

On startup, one SQL aggregation checks that a nonempty log starts at 1 and has as many rows as its last index. Because indexes are positive and unique, this detects a missing first entry or a gap in either the committed prefix or uncommitted suffix. The check runs in the startup read transaction without decoding payloads. A damaged log is rejected, not repaired.

Live prefix matching checks whether a matching predecessor at index N has all rows from 1 through N. A primary-key range count proves index continuity, not payload integrity or the validity of data beyond N. A gap inside the checked prefix, including a missing predecessor with a later row, raises `StorageError`. The empty predecessor `(0, 0)` needs no count. Counting visits rows in the range and can be linear in prefix length, but does not decode payloads. Point reads such as `term_at()` and `result_at()` keep their own bounded checks.

`validated_progress()` reads the tail and durable watermarks and uses the same range count through the observed tail, all within one deferred SQLite read transaction. Ordinary `progress()` checks the tail and watermarks without counting log rows. The validated read raises `StorageError` on a gap, invalid progress metadata, or a SQLite read failure. It does not write or decode historical commands, and it skips the count on an empty log. The count is linear in the rows visited and is intended for checks before campaigning and leader promotion, not routine progress polling. It does not validate historical terms, payloads or application records, and does not reserve the log for later writes. Consensus must explicitly adopt this method in a separate integration change.

Standalone replication prefix matching uses one SQLite read transaction; follower reconciliation repeats that check and validates incoming overlap on the same `log_write_transaction()` connection it uses to append or replace a suffix. An empty heartbeat does not truncate the log. Storage protects the committed prefix and enforces the local tail bound; consensus validates the leader and term, handles detected corruption, and bounds follower commitment by the smaller of the leader's advertised commit index and the request's matched index. The merge itself does not advance commitment. A follower must acknowledge successful persistence **only after the required transaction contexts exit successfully**, not when a staged operation returns.

The shared replication operation `reconcile_follower()` uses scoped reconciliation and commitment together in SQLite. It writes the reconciled log and advances commitment to `max(existing_commit, min(leader_commit, request_match_index))` in one writer transaction. A negative match does not write; a failed write or COMMIT rolls back both changes. A successful writer commit survives reopening, and ordered application remains a separate operation. For empty batches, a single read snapshot checks the predecessor and progress; it avoids the writer unless a matched request must advance commitment. Any advancing heartbeat revalidates inside the writer transaction.

`MergeResult.match_index` identifies the request's matched prefix, not the commit watermark. The caller reads durable `progress()` separately to find pending application, which may include previously committed entries beyond this request's match. A failure in that later read is not a rollback of reconciliation; retry or recovery can find the durable backlog. Leader-side quorum commitment still uses standalone `advance_commit()`.

The combined transaction protects the interval between reconciliation and commitment, not the database's runtime ownership. Keep one consensus and application owner per node database. Independent writers can still act outside that interval, and writes that genuinely need SQLite's writer may still contend. The shared consensus integration is separate.

If SQLite aborts the outer transaction (for example, on `SQLITE_FULL` or a trigger using `RAISE(ROLLBACK)`), the scoped handle rejects further writes and context exit raises even if the caller caught the original error. No replacement transaction is started. If only a statement fails and the outer transaction survives, the savepoint restores that operation and earlier staged work can still commit. If SQLite already discarded the savepoint, storage does not attempt to roll back to it or release it.

## 7. Replication progress

`0 <= last_applied <= commit_index <= last_log_index`

```mermaid
flowchart LR
    A["1–3: applied"] --> B["4–6: committed, not yet applied"] --> C["7–8: stored, not committed"]
```

With tail 8, commit index 6 and applied index 3, only entries 4–6 are pending application. The tail is read from the log rather than stored twice. A valid delayed or repeated `advance_commit()` request is a no-op after validating persisted progress; an index beyond the tail is rejected. Appending does not commit, and advancing commitment does not apply.

Standalone `advance_commit()` reads and validates the tail and watermarks in one SQLite read snapshot. If the target is already satisfied, it returns without acquiring the writer: durable commitment cannot decrease through supported storage operations. Otherwise it closes the read transaction and starts a separate writer transaction, which rechecks progress and tail before updating. Another writer may have advanced commitment or shortened the uncommitted suffix in between. A genuine advance still waits for SQLite's single writer and returns only after a successful commit. This avoids contention for satisfied targets, not for updates that must acquire the writer.

## 8. Auction state

The auction table holds the latest **applied** snapshot. Auction IDs are exact strings; prices and bids are positive whole LKR, not floating-point values. The SQLite status labels `OPEN` and `CLOSED` map to the existing protobuf enum values. Before any accepted bid, the three highest-bid columns are NULL and the corresponding protobuf fields are absent. Once a bid is stored, the full UUID and display name accompany the amount. Two bidders can share a name without sharing an identity.

`auction_snapshot(auction_id)` reads auction data and `last_applied` in one read transaction. For a missing auction it still returns the actual applied index. This is a consistent **local** view, not proof that the node is up to date or authorized to serve a linearizable read. The future auction adapter must obtain a consensus read barrier and check that the returned snapshot covers the barrier index.

## 9. Request deduplication and results

`processed_requests` links a request ID to its first log index. `applied_results` stores a serialized response under **each applied mutation's row index**. `ClientResult.committed_log_index` identifies the returned outcome, so it can be older than that row on an exact retry.

Example: auction A001 is open at LKR 50,000. Bob's bid of LKR 60,000 at index 2 succeeds, but the response is lost. The client retries with the same request ID and payload.

| Log index | Event | `processed_requests` change | `applied_results` row → result code, embedded `committed_log_index` |
| --- | --- | --- | --- |
| 1 | Create A001, request `create-1` | `create-1 → 1` | `1 → RESULT_CODE_OK, 1` |
| 2 | Accept Bob's bid, request `bid-1` | `bid-1 → 2` | `2 → RESULT_CODE_OK, 2` |
| 3 | Exact retry of `bid-1` | None | `3 → RESULT_CODE_OK, 2`; same original response |
| 4 | Reuse `bid-1` with LKR 65,000 | None | `4 → RESULT_CODE_ID_CONFLICT, 4` |
| 5 | New request `bid-2`, LKR 55,000 | `bid-2 → 5` | `5 → RESULT_CODE_BID_TOO_LOW, 5` |
| 6 | NoOp | None | No row |

The final highest bid is still LKR 60,000. The state machine classifies exact retries versus conflicts and makes the auction decisions. Storage checks that an exact retry keeps the original result, including its original index and snapshot, and that a changed payload with the same request ID returns `ID_CONFLICT` at the current index. Identity includes the command kind and defined payload fields (including optional presence and bidder name), not unknown protobuf fields or Raft metadata. The first mapping and outcome are never overwritten.

`recorded_request()` reads the original and progress in the same SQLite snapshot. It returns `None` for an unknown request with valid progress, and raises `StorageError` if the original index exceeds `last_applied`. Private application reads can see their own staged request before advancing that watermark.

`result_at()` uses one snapshot for the applied watermark and outcome lookup. A positive index above `last_applied` or an existing applied NoOp without a result returns `None`. An applied mutation returns its persisted result, including the original outcome index on a retry. A missing log row inside the applied prefix, or a missing result for an applied mutation, raises `StorageError`. This checks the requested position, not the entire log; startup continuity validation and consensus suspension after detected corruption are separate.

## 10. Atomic application

```mermaid
flowchart TD
    A["BEGIN IMMEDIATE"] --> B["Read and validate progress"]
    B --> C{"Committed entry pending?"}
    C -->|No| N["End transaction without writes; return None"]
    C -->|Yes| D["Read and validate last_applied + 1"]
    D --> E["Invoke state machine with transaction handle"]
    E --> F["Stage auction state and original request/result as appropriate"]
    F --> G["Validate outcome; store retry or conflict result if needed"]
    G --> H["Advance last_applied"]
    H --> I["COMMIT; return applied index only on success"]
    B -.->|Invalid progress| R["Rollback active transaction; surface error"]
    D -.->|Missing or invalid entry| R
    E -.->|Failure| R
    G -.->|Failure| R
    H -.->|Failure| R
    I -.->|Commit fails| R
```

`apply_next_committed(state_machine)` applies at most one entry. It obtains the writer lock before choosing the next index. For a new mutation, the state machine's `put_request()` already stages the original result **and** mapping under a savepoint; storage validates that the returned result matches rather than inserting a second copy. An original successful create, bid, or close must include a snapshot equal to the target auction row read in the same transaction, including optional-field presence. An inconsistency rolls back before `last_applied` advances. Rejections need not include a snapshot, and exact retries keep their historical snapshot even after a newer bid or closure.

| Outcome | Auction state | Request and result writes | Applied index |
| --- | --- | --- | --- |
| Accepted | May update the target auction | Insert first mapping and original result | Advance |
| Deterministic rejection | Unchanged | Insert first mapping and rejection result | Advance |
| Exact retry | Unchanged | Keep mapping and original result; save a replay at the current index | Advance |
| ID conflict | Unchanged | Keep mapping and original result; save conflict at the current index | Advance |
| NoOp | Unchanged | State machine returns `None`; no result or mapping | Advance and return the applied index |
| Transaction failure | Roll back staged changes | Roll back staged changes | Do not acknowledge success; check persisted state if commit outcome is uncertain |

Raft commitment authorizes application; SQLite `COMMIT` makes one local application durable. The callback must be deterministic and avoid external effects or network waits: after a rollback it can run again, and SQLite cannot undo an external action.

## 11. Crash recovery

```mermaid
sequenceDiagram
    participant N as Restarted node
    participant S as SQLiteStorage
    participant R as SQLiteReplication
    N->>S: open the same database path
    S-->>N: Validated database, no automatic replay
    N->>S: load_hard_state()
    N->>R: validated_progress()
    R-->>N: Example: tail 8, commit 6, applied 3
    N->>R: apply_committed(6)
    loop Indexes 4 through 6
        R->>S: apply_next_committed(state_machine)
    end
    Note over N,R: Entries 7 and 8 remain uncommitted
```

The recommended startup sequence is to obtain exclusive runtime ownership of the node database, reopen the configured path, restore the persisted term and vote, and construct one replication facade with the node's state machine. Use `validated_progress()` to check continuity before replay. Pass its durable `commit_index`, not the tail or a peer's advertised index, to `apply_committed()`. Confirm that `last_applied` reached the startup target before handing the facade to runtime. Keep client traffic gated while validation or replay is incomplete. A caught-up local database alone does not grant authority to serve auction requests.

If the process exits after recording the commit watermark, the log is still available for application. If a callback or its transaction fails, only that entry's staged changes roll back; reopen or retry from the durable `last_applied + 1`. If local application committed before exit, the applied index prevents replay and the original request result can be retrieved even if the reply was lost. An exact retry at a new committed index uses the original request mapping and outcome rather than performing the mutation again. Hard state and the uncommitted suffix are not reset by reopening.

These cases are verified with explicit replay. Opening a database and constructing the facade do not call the state machine. Structural validation failures are not repaired by replay, and startup validation does not audit every historical outcome. The production startup coordinator still needs to enforce ownership, handle failure, drive replay, and control when the node begins serving.

## 12. Concurrency

SQLite allows one writer at a time per database. `BEGIN IMMEDIATE` serializes concurrent application, commitment and suffix writes so each operation validates the current state under the lock. A second application attempt selects the next index only after the first transaction finishes. A rollback can cause that index to be tried again; a successful local commit cannot cause it to be applied twice.

WAL permits readers to see a consistent committed snapshot while a writer stages changes. A reader does not see a bid paired with the wrong applied index. WAL does not provide unlimited writers; lock waits can time out. The application transaction handle is confined to the callback and invalidated on return or failure. The log transaction handle is valid only inside its context.

## 13. Public storage API

All methods below are on `SQLiteStorage`. Unless stated otherwise, missing or corrupt required records, contention timeouts, and SQLite failures raise `StorageError`; invalid values raise `ValueError` (incorrect argument types can raise `TypeError`). Mutations return only after their own context commits, except work staged on a yielded transaction handle.

| Method and arguments | Responsibility and return | Preconditions and specific failures |
| --- | --- | --- |
| `SQLiteStorage(database_path, *, timeout_seconds=5.0)` | Construct a path/timeout configuration only | File path and valid finite nonnegative lock timeout; operations require the instance returned by `create()` or `open()` |
| `create(database_path, *, timeout_seconds=5.0)` | Return newly initialized storage | Existing file or setup failure raises `StorageError` |
| `open(database_path, *, timeout_seconds=5.0)` | Return validated existing storage | Missing, incompatible or invalid database raises `StorageError` |
| `load_hard_state()` | Return `HardState` | Missing singleton is an error, not an initial value |
| `save_hard_state(state)` | Persist term/vote atomically; return `None` | Valid term and vote transition; no term regression or changing a cast vote within its term |
| `last_log_position()` | Return `(index, term)` or `(0, 0)` | Both values come from the same tail query |
| `entry_at(index)` | Return detached `LogEntry` or `None` | Positive index; malformed persisted entry raises `StorageError` |
| `term_at(index)` | Return term, `0` for index zero, or `None` for a missing positive index | Nonnegative index |
| `entries_from(index, *, limit)` | Return a bounded, ordered tuple of detached entries | Positive start and limit; persisted gap in the returned range is an error |
| `append_local(entry)` | Append one entry; return `None` | Next sequential index, valid metadata and command, nondecreasing term |
| `append_entries(entries)` | Append an atomic batch; return `None` | Same constraints across batch; empty batch is allowed |
| `replace_suffix(start_index, entries)` | Replace an uncommitted suffix atomically; return `None` | Positive start above commit, no gap, nonempty sequential replacement |
| `truncate_suffix(start_index)` | Explicitly remove an uncommitted suffix; return `None` | Positive start above commit and no later than tail + 1 |
| `log_write_transaction()` | Context manager yielding transaction-scoped log reads, writes and progress operations | Use the handle only inside an active context; acknowledge only after successful exit. No standalone writes or network I/O inside it |
| `progress()` | Return coherent `LogProgress` without a continuity scan | Progress invariant and singleton must be valid |
| `validated_progress()` | Return coherent `LogProgress` and check index continuity through its tail in the same snapshot | Gaps, invalid metadata, and read failures raise `StorageError` |
| `advance_commit(through_index)` | Persist caller-authorized watermark; return `None` | Nonnegative index within the stored tail; valid lower/equal targets need no writer in the standalone call |
| `apply_next_committed(state_machine)` | Return the applied index, or `None` if no work | Valid next committed entry and compliant callback; callback failures propagate and abort |
| `auction_snapshot(auction_id)` | Return `AuctionSnapshot(auction_or_none, applied_index)` | Nonblank auction ID; no authority or quorum guarantee |
| `recorded_request(request_id)` | Return applied original `RecordedRequest` or `None` | Nonblank request ID; invalid progress, a broken linked record, or an original index above `last_applied` is an error |
| `result_at(index)` | Return detached per-index `ClientResult`, or `None` above `last_applied` or for an applied NoOp without a result | Positive index; a missing applied log row or a missing applied mutation result raises `StorageError` |

The storage class is not the full `Replication` protocol. Consensus integration should use the replication facade, which owns the scoped log reconciliation and invokes `StateMachine.apply(entry, transaction)` for application. Do not call private row helpers from consensus, RPC handlers, or client code.

## 14. Experimental verification

Verified on Windows with Python **3.12.14** and its built-in SQLite **3.53.1** using the existing virtual environment:

```powershell
.\.venv\Scripts\python.exe -m pytest -p no:cacheprovider
.\.venv\Scripts\python.exe -m pytest tests/integration/test_storage_recovery.py tests/integration/test_storage_concurrency.py -p no:cacheprovider
```

**Phase 2A.13 verification:** 357 full-suite tests and 12 focused integration tests passed (9 recovery, 3 concurrency).

**Historical results:** Phase 2A.9 reported 328 full-suite and 12 focused integration passes. The Phase 2A.8 baseline before those integration tests was 316; that phase also recorded three consecutive passing integration runs.

- [Recovery tests](../tests/integration/test_storage_recovery.py) observed preservation of mixed log progress, committed-but-unapplied recovery and restart-safe original results. Isolated workers exited after log commitment, after an auction write, after staging request and result, just before SQLite executed application COMMIT, and after successful application before a simulated reply. Hard-state persistence was also tested after an abrupt exit. Reopening retained the last complete durable state without removing WAL files.
- [Concurrency tests](../tests/integration/test_storage_concurrency.py) used four application workers and verified order from the callback sequence, not the order threads returned. Readers observed coherent snapshots, and interleaved commitment/application maintained the watermark invariant.
- The three-database test ran normal application, restart-and-resume, and crash-and-recover against the same history. The databases agreed on auction state including bidder UUID/name and amount, outcomes, mappings, committed prefix and progress. Advancing one database left the other two unchanged.

These results establish local behavior under the tested process-crash and concurrency schedules, and deterministic storage-level consistency with scripted histories. They do not establish network replication, cluster consensus safety, physical power-loss resilience, disk corruption recovery, or distributed availability. See the [test plan](TEST_PLAN.md) for planned network scenarios.

## 15. Limitations and future integration

- Production reconciliation and application orchestration, the deterministic auction state machine, consensus coordination, and startup recovery must be wired in. Local reads are not authoritative until the read barrier is integrated.
- When processing follower acknowledgements, the leader must revalidate leadership, current term, and which replication request the response acknowledges before counting it or advancing commitment. The current-term quorum rule belongs to consensus. Do not hold a SQLite write transaction across network I/O.
- Startup rejects known structural damage but does not replay or audit all historical application results, verify a node's identity, or repair corruption.
- The schema has no node ID binding. Deployment must keep the right database and volume attached to each node. There is no snapshot compaction or automatic schema migration.
- Version 1 accepts only its own schema and requires complete highest-bid fields when a bid is present. Older nameless protobuf messages remain decodable, but importing nameless historical auction rows is outside this storage baseline. The broader legacy discussion in [Interfaces](INTERFACES.md#compatibility-with-older-messages) does not imply a storage migration path.
- The [repository setup](DEVELOPMENT.md#configuration-and-planned-runtime) describes the planned runtime. The SQLite primitives operate locally; their presence does not make the overall auction service operational.
