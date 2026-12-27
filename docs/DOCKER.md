
# Docker Deployment Guide

## 1. Overview

This guide describes the Docker-based development and deployment
configuration for the distributed auction system.

The configuration provides a reproducible environment for three
auction nodes, container networking, persistent storage and testing.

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

Protocol Buffer modules are generated during the image build.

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

## 6. Run Automated Tests

Run all project tests inside Docker:

```bash
docker run --rm distributed-auction:dev python -m pytest -v
```

Alternatively:

```bash
docker compose run --rm --no-deps n1 python -m pytest -v
```

### Recorded Test Results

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

These results represent the available component and contract tests
at the time of testing.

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

The following commands are intended for use after the node runtime
and gRPC service integration are completed.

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

Restart the same node with its existing storage:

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

- Heartbeat tracking
- Election timeout monitoring
- Peer failure suspicion
- Peer recovery detection
- Simulated network delays
- Simulated message drops
- Simulated network partitions
- RPC deadline preservation

The failure monitor and fault-aware transport are tested separately.

Integration with the consensus and replication components is
required for complete distributed fault tolerance.

## 11. Current Status

Completed:

- Docker development image
- Three-node Compose configuration
- Configuration loading for all three nodes
- Automated component and contract testing
- Basic container network connectivity
- Basic persistent volume testing

Pending:

- Integrated auction cluster startup
- Inter-node gRPC communication
- Leader failure and re-election
- Network partition and recovery experiments
- Database recovery and replication catch-up
- Five-node cluster deployment and testing
- Distributed performance measurements

## 12. Conclusion

The Docker configuration provides a reproducible development
environment for the distributed auction system.

All 61 available automated tests passed inside Docker.

Complete system-level fault tolerance must be evaluated after
the consensus, replication, transport and node runtime components
are integrated.
