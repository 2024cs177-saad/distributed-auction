
"""Owner: Dishandanth.

Runtime loading and validation of the example cluster JSON, selected node and
timeout settings; see docs/DEVELOPMENT.md.
"""

import json
from pathlib import Path


def load_config(config_path):
    with open(config_path, "r", encoding="utf-8") as file:
        config = json.load(file)

    return config


def validate_timeouts(config):
    heartbeat = config.get("heartbeat_interval_ms")
    election_min = config.get("election_timeout_min_ms")
    election_max = config.get("election_timeout_max_ms")
    rpc_deadline = config.get("rpc_deadline_ms")
    client_timeout = config.get("client_operation_timeout_ms")
    values = [
        heartbeat,
        election_min,
        election_max,
        rpc_deadline,
        client_timeout
    ]

    for value in values:
        if type(value) is not int or value <= 0:
            raise ValueError("Timeouts must be positive integers")

    if heartbeat >= election_min:
        raise ValueError(
            "Heartbeat interval must be below election timeout"
        )

    if election_min > election_max:
        raise ValueError(
            "Invalid election timeout range"
        )


def validate_nodes(config):
    nodes = config.get("nodes")

    if not isinstance(nodes, list) or not nodes:
        raise ValueError("Nodes must be a non-empty list")

    node_ids = set()
    addresses = set()
    database_paths = set()

    for node in nodes:
        if not isinstance(node, dict):
            raise ValueError("Invalid node configuration")

        node_id = node.get("id")
        host = node.get("host")
        port = node.get("port")
        database_path = node.get("database_path")

        if not isinstance(node_id, str) or not node_id.strip():
            raise ValueError("Invalid node ID")

        if not isinstance(host, str) or not host.strip():
            raise ValueError("Invalid host")

        if type(port) is not int or not 1 <= port <= 65535:
            raise ValueError("Invalid port")

        if not isinstance(database_path, str) or not database_path.strip():
            raise ValueError("Invalid database path")

        if node_id in node_ids:
            raise ValueError("Duplicate node ID")

        if (host, port) in addresses:
            raise ValueError("Duplicate node address")

        try:
            resolved_path = Path(database_path).resolve()
        except (OSError, RuntimeError, ValueError) as exc:
            raise ValueError("Invalid database path") from exc

        if resolved_path in database_paths:
            raise ValueError("Duplicate database path")

        node_ids.add(node_id)
        addresses.add((host, port))
        database_paths.add(resolved_path)


def select_node(config, node_id):
    for node in config["nodes"]:
        if node["id"] == node_id:
            return node

    raise ValueError(f"Unknown node ID: {node_id}")


def get_peer_ids(config, node_id):
    select_node(config, node_id)

    peer_ids = []

    for node in config["nodes"]:
        if node["id"] != node_id:
            peer_ids.append(node["id"])

    return tuple(peer_ids)


def get_timeouts_seconds(config):
    validate_timeouts(config)

    return {
        "heartbeat_interval": config["heartbeat_interval_ms"] / 1000,
        "election_min": config["election_timeout_min_ms"] / 1000,
        "election_max": config["election_timeout_max_ms"] / 1000,
        "rpc_deadline": config["rpc_deadline_ms"] / 1000,
        "client_timeout": config["client_operation_timeout_ms"] / 1000
    }

def get_peer_endpoints(config, node_id):
    select_node(config, node_id)

    peer_endpoints = {}

    for node in config["nodes"]:
        if node["id"] != node_id:
            peer_endpoints[node["id"]] = (
                node["host"],
                node["port"]
            )

    return peer_endpoints

def load_node_config(config_path, node_id):
    config = load_config(config_path)

    if not isinstance(config, dict):
        raise ValueError("Configuration must be a JSON object")

    validate_nodes(config)

    timeouts = get_timeouts_seconds(config)

    current_node = select_node(config, node_id)
    peer_ids = get_peer_ids(config, node_id)
    peer_endpoints = get_peer_endpoints(config, node_id)

    logging_level = config.get("logging_level", "INFO")

    if logging_level not in (
        "DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"
    ):
        raise ValueError("Invalid logging level")

    return {
        "current_node": current_node,
        "peer_ids": peer_ids,
        "peer_endpoints": peer_endpoints,
        "timeouts": timeouts,
        "logging_level": logging_level
    }
