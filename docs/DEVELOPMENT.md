# Development

Install Git and Python 3.11 or 3.12. Docker with the Compose plugin will be needed for the future container demonstration, not for contract tests. Follow the [branch setup](#branch-setup-after-the-foundation-pr-merges) before installing dependencies or generating protobuf modules.

## Windows PowerShell

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements-dev.txt
.\.venv\Scripts\python.exe scripts/generate_proto.py
.\.venv\Scripts\python.exe -m pytest tests/contracts
```

If using 3.11, pass `-3.11`. If the Python launcher is absent, invoke the installed Python executable directly to create the environment.

## Linux / macOS

```sh
python3.12 -m venv .venv
.venv/bin/python -m pip install -r requirements-dev.txt
.venv/bin/python scripts/generate_proto.py
.venv/bin/python -m pytest tests/contracts
```

Use `python3.11` if installed instead. You can run all currently available tests with the same interpreter and `-m pytest` from the repository root.

The generator resolves inputs and outputs from its own location, so the working directory need not be the repository root. It writes `*_pb2.py` and `*_pb2_grpc.py` under [proto/](../proto/). Do not edit or commit generated files. Regenerate after checkout, dependency upgrades, or schema changes. Runtime installations use [requirements.txt](../requirements.txt) and need the generated modules supplied by a development/build environment. Do not generate at runtime in a production image; generate during its future build.

## Configuration and planned runtime

Both [three-node](../configs/cluster-3.example.json) and [five-node](../configs/cluster-5.example.json) JSON files describe the **whole** fixed cluster. Each process will be given the configuration path and its own node ID (e.g. planned flags `--config` and `--node-id`). The loader is not implemented yet.

| Field | Meaning |
| --- | --- |
| `nodes` | List of objects with unique string `id`, dialable `host`, integer TCP `port`, and per-node `database_path` (relative paths resolve from the repository root). |
| `heartbeat_interval_ms` | 100 ms, leader heartbeat scheduling interval. |
| `election_timeout_min_ms`, `election_timeout_max_ms` | 500–900 ms randomized election interval, sampled anew on reset. Equal bounds are allowed for controlled fixed-timeout trials. |
| `rpc_deadline_ms` | 200 ms per peer call; clamp to any shorter enclosing deadline. |
| `client_operation_timeout_ms` | 3500 ms overall default client operation budget, including redirects and retries. |
| `logging_level` | Python logging level name; example `INFO`. |

These are development defaults, not measured settings. Validate positive timing values, heartbeat interval below the minimum election timeout, ordered timeout bounds, unique identities and endpoints, distinct database paths, and a selected node present in the config. The examples use `127.0.0.1`, ports 50051–50055, and distinct paths under `runtime/`. Majority is `floor(number_of_nodes / 2) + 1` using configured membership, including failed or suspected peers. Never assume a fixed leader.

Dishandanth will add root `Dockerfile`, `docker-compose.yml`, and deployment/fault controls in [scripts/](../scripts/). Compose configs should use service names (e.g. `n1`) for peer destinations, bind inside containers to a reachable interface, publish distinct host ports for host clients, and mount one persistent volume per node. Native runs launch one process per ID with separate DB paths. Plan controls for stop/start, directional partition, delay/drop, and heal; log the exact action, target, and run ID. Preserve the volume when restarting and use a different clean dataset when starting an independent experiment.

## Branch setup after the foundation PR merges

Keep `main` stable; use `dev` for reviewed integration. The integrated foundation is available on `origin/dev` after the foundation PR merges into `dev`.

### New member cloning the repository

A plain `git clone` checks out the remote's default branch (`main`), not necessarily the branch with the integrated foundation. To start on `dev` after the PR merges:

```sh
git clone --branch dev https://github.com/2024cs177-saad/distributed-auction.git
cd distributed-auction
git fetch origin
```

If you already cloned without `--branch dev`, run `git fetch origin` from the clone and continue below. Do not start your feature work from `main`.

Use your assigned branch name in place of `feature/replication` in these examples. If your branch already exists on the remote, check it out and then follow the existing-member update steps below:

```sh
git switch --track origin/feature/replication
```

If the assigned branch does **not** exist locally or on the remote, create it from the fetched `origin/dev` instead:

```sh
git switch --no-track -c feature/replication origin/dev
```

### Existing member updating an individual branch

Use your existing local feature branch. Check `git status` before switching or merging. If there are uncommitted changes, save them in an appropriate commit or stash them (including untracked work if needed) and restore them after the update. Do not discard your changes. From your clean feature branch:

```sh
git fetch origin
git merge origin/dev
git status
```

Merging brings in the foundation without rewriting your existing commits. If there are conflicts, resolve them with the affected owners before completing the merge. Regenerate protobuf and run the contract tests after updating.

### Opening a pull request

Commit only your intended changes, push your individual branch normally, then in GitHub open a pull request with base `dev` and compare branch your individual branch. Describe what changed, include test commands/results and experimental evidence if available, and request teammate review. Keep shared interface changes in a coordinated PR with matching schema, contracts, docs and tests; notify every affected owner before integrating. See [Team responsibilities](TEAM_RESPONSIBILITIES.md).
