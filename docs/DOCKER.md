
# Docker Deployment Guide

## 1. Overview

This guide describes the Docker-based development and deployment
configuration for the distributed auction system.

### Current Status: Deployment Scaffolding

The current Docker configuration is deployment scaffolding.

It provides a reproducible environment for image building,
three-node configuration, container networking, persistent
volumes and automated testing.

The Docker Compose services reference `src.node`, which is
currently a placeholder awaiting runtime integration.

Full auction node startup requires integration of the node
entry point with the consensus, storage, replication,
logical clock, failure monitor and gRPC communication components.

Actual cluster startup, leader failover, partition healing
and persistent database recovery have not yet been validated.

These experiments are planned for group integration.

## 2. Prerequisites

- Git
- Docker Engine or Docker Desktop
- Docker Compose
- GitHub Codespaces (optional)

Verify the installation:

```bash
docker --version
docker compose version
docker run --rm hello-world
```

## 3. Docker Files

| File | Purpose |
|---|---|
| Dockerfile | Builds the Python development image |
| .dockerignore | Excludes unnecessary build files |
| compose.yaml | Defines three node services |
| configs/cluster-3.docker.json | Defines Docker cluster settings |

The Docker image uses Python 3.12 and installs the project
dependencies from the requirements files.

Protocol Buffer modules are generated during the image build
using the shared project dependencies.

Generated project Protocol Buffer and gRPC modules should
not be committed to the repository.

## 4. Cluster Configuration

The three-node cluster uses Docker service names for communication.

| Node | Hostname | Port | Persistent Volume |
|---|---|---|---|
| n1 | n1 | 50051 | n1-data |
| n2 | n2 | 50052 | n2-data |
| n3 | n3 | 50053 | n3-data |

Each node has a separate database path.

- n1: runtime/n1/auction.sqlite3
- n2: runtime/n2/auction.sqlite3
- n3: runtime/n3/auction.sqlite3

The configured timing parameters are:

| Parameter | Value |
|---|---|
| Heartbeat interval | 100 ms |
| Minimum election timeout | 500 ms |
| Maximum election timeout | 900 ms |
| RPC deadline | 200 ms |
| Client timeout | 3500 ms |

### Configuration Validation

The configuration loader validates:

- Unique node IDs
- Unique host and port combinations
- Unique resolved database paths
- Valid port numbers
- Positive integer timeout values
- Required timeout fields
- Valid election timeout ranges
- Selected node ID
- Logging level

Database paths are resolved before uniqueness comparison
to detect equivalent paths that refer to the same location.

### Peer Endpoint Mapping

The configuration loader exposes peer IDs and their
corresponding host and port information.

For example, the Docker configuration for n1 is expected
to provide the following peer endpoint mapping:

```python
{
    "n2": ("n2", 50052),
    "n3": ("n3", 50053)
}
```

The selected node is excluded from its own peer mapping.

The endpoint mapping is intended for integration with
the fault-free peer transport implementation.

## 5. Build the Docker Image

Run the following commands from the repository root.

```bash
docker build -t distributed-auction:dev .
```

Alternatively, build using Docker Compose:

```bash
docker compose build
```

Validate the Compose configuration:

```bash
docker compose config --quiet
```

These commands can be used before full node runtime integration.

## 6. Run Automated Tests

Run all project tests inside Docker:

```bash
docker run --rm distributed-auction:dev python -m pytest -v
```

Alternatively:

```bash
docker compose run --rm --no-deps n1 python -m pytest -v
```

These commands override the planned node startup command
and allow component testing before runtime integration.

### Historical Docker Test Results

| Test Category | Passed |
|---|---:|
| Contract tests | 26 |
| Configuration tests | 7 |
| Failure monitor tests | 10 |
| Fault transport tests | 15 |
| Basic failure detector tests | 3 |
| Total | 61 |

Recorded environment:

- Operating system: Linux
- Python: 3.12.16
- pytest: 8.4.2
- Execution time: 0.82 seconds
- Failed tests: 0
- Docker implementation commit: 54b7f47

These results represent the available component and contract
tests at the time of the original Docker testing.

They do not represent the latest integrated repository test suite.

### PR Review Correction Tests

The following targeted tests were executed locally after
the configuration and failure monitor documentation corrections.

| Test Category | Passed | Execution Time |
|---|---:|---:|
| Configuration tests | 14 | 0.08 seconds |
| Failure monitor tests | 10 | 0.08 seconds |

Recorded environment:

- Operating system: Windows
- Python: 3.13.3
- pytest: 8.4.2

The configuration tests include regression coverage for:

- Equivalent database paths
- Peer endpoint mapping
- Missing required timeout fields

These results were obtained locally, not inside Docker.

### Full Repository Test Results

After merging the latest available dev branch and completing
the PR review corrections, the full repository test suite
was executed locally using:

```bash
python -m pytest
```

| Test Result | Value |
|---|---|
| Previous baseline | 493 tests |
| New regression tests | 7 |
| Total tests | 500 |
| Passed | 500 |
| Failed | 0 |
| Success rate | 100% |
| Execution time | 21.08 seconds |
| Operating system | Windows |
| Python version | 3.13.3 |
| pytest version | 8.4.2 |

The full repository test suite passed successfully.

The seven new configuration regression tests include:

- Equivalent database path validation: 1 test
- Peer endpoint mapping: 1 test
- Missing required timeout fields: 5 tests

The full test suite includes contract, configuration,
failure monitoring, fault transport, storage, replication,
election, heartbeat and voting tests.

These results confirm that the PR review corrections did not
introduce failures in the available automated test suite.

The tests were executed locally, not inside Docker.

The latest Docker image rebuild and test execution remain
pending and must be validated during group integration.

## 7. Docker Networking

Docker Compose provides a shared network for the node services.

Inspect the available networks:

```bash
docker network ls
```

A temporary HTTP server and client were used to verify communication
between two containers on the Compose network.

The observed HTTP response status was 200.

This confirms basic container connectivity and DNS resolution,
but does not establish integrated auction gRPC communication.

Actual inter-node gRPC communication must be validated after
the peer transport and node runtime implementations are integrated.

## 8. Persistent Storage

Each node has its own named Docker volume.

List the available volumes:

```bash
docker volume ls
```

A persistence test was performed by writing a temporary text file
to the n1 volume, removing the container and reading the file
from a newly created container.

The stored data was successfully recovered.

This verifies basic volume persistence, not auction database
recovery or replicated log catch-up.

Do not remove persistent volumes during node restart tests.

The command `docker compose down -v` removes Compose-managed
named volumes and must not be used when stored data is required.

## 9. Cluster Startup

### Runtime Integration Required

The current `src.node` module is a placeholder.

The following startup commands are provided for future use
after node runtime and gRPC service integration are completed.

Do not use these commands as evidence of a functioning
auction cluster until the runtime has been implemented
and validated.

Start the cluster:

```bash
docker compose up -d
```

Check container status:

```bash
docker compose ps
```

View node logs:

```bash
docker compose logs -f n1
```

Stop a node:

```bash
docker compose stop n1
```

Start the same node with its existing storage:

```bash
docker compose start n1
```

Stop and remove cluster containers while retaining named volumes:

```bash
docker compose down
```

The startup commands must be validated after the node entry point,
command-line arguments and service binding are implemented.

## 10. Fault Tolerance Support

The fault tolerance components provide:

- Heartbeat contact tracking
- Election timeout monitoring
- Peer failure suspicion
- Peer contact recovery detection
- Simulated network delays
- Simulated message drops
- Simulated network partitions
- RPC deadline preservation

The failure monitor and fault-aware transport are tested separately.

Integration with the consensus and replication components is
required for complete distributed fault tolerance.

### Peer Suspicion Semantics

Peer suspicion indicates missing direct contact within the
configured suspicion timeout.

It does not independently establish node failure.

A peer may be suspected because of network delay,
message loss, network partition or an actual node failure.

Suspected peers remain members of the configured cluster
and continue to count towards the majority quorum calculation.

The failure monitor does not independently change cluster
membership, leadership or consensus terms.

Consensus retains authority over term, role and
election timer-reset eligibility.

### Standalone Heartbeat Demo

The standalone heartbeat demo has been removed from the
current implementation to avoid dependency incompatibility
with the shared project requirements.

The actual auction heartbeat mechanism is handled through
the consensus and cluster communication components.

The failure monitor and fault-aware transport implementations
remain part of the project.

## 11. Current Status

### Completed

- Docker development image
- Three-node Compose configuration
- Configuration loading for all three nodes
- Historical automated component and contract testing
- Basic container network connectivity testing
- Basic persistent volume testing
- Resolved database path validation
- Peer endpoint mapping
- Missing timeout field validation
- Seven new configuration regression tests
- Standalone heartbeat demo removal
- Peer suspicion documentation
- Docker deployment scaffolding documentation
- Full repository testing: 500 tests passed

### Pending

- Latest Docker image rebuild and test execution
- Peer endpoint integration with the actual peer transport
- Integrated auction cluster startup
- Inter-node gRPC communication
- Leader failure and re-election experiments
- Network partition and recovery experiments
- Database recovery and replication catch-up
- Five-node cluster deployment and testing
- Distributed performance measurements

The system-level experiments are planned for group integration.

## 12. Conclusion

The Docker configuration provides a reproducible development
environment and deployment scaffolding for the distributed
auction system.

The original Docker testing successfully passed all 61
available automated tests at the time of execution.

After merging the latest available dev branch and completing
the PR review corrections, all 500 repository tests passed
locally in 21.08 seconds, with zero failures.

The updated configuration loader, failure monitor and
fault-aware transport provide the foundation for fault
tolerance integration with the distributed auction system.

Complete system-level fault tolerance must be evaluated after
the consensus, replication, transport and node runtime components
are integrated.

The current Docker configuration must not be presented as
a fully validated distributed auction deployment.
