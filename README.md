# Distributed Online Auction System

University of Colombo School of Computing (UCSC) · SCS2314 — Middleware Architecture

This academic project designs a fault-tolerant auction for concurrent clients. Clients will create an auction, place bids in integer Sri Lankan rupees, fetch an auction, close it manually, find the winner, and inspect a node's local status.

The bid contract identifies bidders by a full UUID generated once per client profile and reused across sessions. A user-selected display name can be shared by different bidders. The planned CLI presents winners as `Winner: Bob (A82F91BC...)`; the short prefix is for display only. See [bidder identity and winner display](docs/INTERFACES.md#bidder-identity-and-winner-display).

**Current status: SQLite storage and local replication are implemented and tested as components.** The protobuf schemas, Python interfaces, and example configurations are present. The [replication core](docs/REPLICATION.md) reconciles local logs, tracks durable progress, applies committed entries with an injected state machine, and reads applied outcomes. The full distributed auction service is still under development: the consensus, production state machine, clients, and deployment are not yet integrated end to end.

The design uses one Python process per replica, unary gRPC/protobuf, a custom Raft-style replicated state machine, SQLite per node, and Lamport clocks for tracing. A three-node cluster needs two nodes for a majority; the recommended five-node demonstration needs three. Docker Compose is planned alongside native Python processes. The five planned fault demonstrations cover leader crash during writes, partitions and healing, clock skew, follower restart, and conflicting bids.

| Member | Responsibility |
| --- | --- |
| Saad | Replication, consistency, persistence, auction logic, bidder validation and winner results, and technical coordination |
| Zayyan | Consensus, peer RPCs, and server wiring |
| Hashim | Time and ordering, CLI, client profiles and winner display, concurrent client, and observations |
| Dishandanth | Failure monitoring, fault injection, configuration, and deployment |

## Set up and validate

Use Python 3.11 or 3.12 and Git. From the repository root on Linux/macOS (see [Development](docs/DEVELOPMENT.md#windows-powershell) for Windows PowerShell):

```sh
python3.12 -m venv .venv
.venv/bin/python -m pip install -r requirements-dev.txt
.venv/bin/python scripts/generate_proto.py
.venv/bin/python -m pytest tests/contracts
```

Contract tests check schemas, imports, serialization, example configurations, and test-only loopback gRPC calls. They do not establish distributed correctness.

## Repository and workflow

- [proto/](proto/): versioned wire contracts.
- [src/](src/): SQLite storage, local replication, shared Python interfaces, and server integration placeholders.
- [client/](client/): CLI and workload runner placeholders.
- [configs/](configs/): three-node and five-node examples.
- [scripts/](scripts/): protobuf generation.
- [tests/](tests/): contract tests, storage unit and integration tests, and planned distributed fault tests.
- [docs/](docs/): architecture, interface semantics, ownership, development, testing, and decision records.

Review the foundation on `feature/project-foundation` before integration into `dev`. A plain clone checks out the remote's default branch (`main`), not `dev`. After the foundation PR merges, new members can clone with `--branch dev` and check out their assigned feature branch; existing members should fetch and merge `origin/dev` into their feature branch to preserve their work and commit history. See [branch setup](docs/DEVELOPMENT.md#branch-setup-after-the-foundation-pr-merges) for both cases. Members work on their own branches and open PRs into `dev`.

[Architecture](docs/ARCHITECTURE.md) · [Storage](docs/STORAGE.md) · [Interfaces](docs/INTERFACES.md) · [Team responsibilities](docs/TEAM_RESPONSIBILITIES.md) · [Development](docs/DEVELOPMENT.md) · [Test plan](docs/TEST_PLAN.md) · [Decisions](docs/DECISIONS.md)
