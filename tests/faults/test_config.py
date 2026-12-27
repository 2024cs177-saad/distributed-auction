import pytest
from src.config import load_node_config


def test_load_valid_config():
    config = load_node_config(
        "configs/cluster-3.example.json",
        "n2"
    )

    assert config["current_node"]["id"] == "n2"
    assert config["current_node"]["port"] == 50052
    assert config["peer_ids"] == ("n1", "n3")
    assert config["timeouts"]["heartbeat_interval"] == 0.1
    assert config["timeouts"]["election_min"] == 0.5
    assert config["timeouts"]["election_max"] == 0.9
    assert config["logging_level"] == "INFO"

def test_unknown_node():
    with pytest.raises(ValueError):
        load_node_config(
            "configs/cluster-3.example.json",
            "n10"
        )


def test_duplicate_node_id():
    from src.config import load_config, validate_nodes

    config = load_config("configs/cluster-3.example.json")

    config["nodes"][1]["id"] = "n1"

    with pytest.raises(ValueError):
        validate_nodes(config)


def test_invalid_port():
    from src.config import load_config, validate_nodes

    config = load_config("configs/cluster-3.example.json")

    config["nodes"][0]["port"] = 70000

    with pytest.raises(ValueError):
        validate_nodes(config)


def test_negative_timeout():
    from src.config import load_config, validate_timeouts

    config = load_config("configs/cluster-3.example.json")

    config["heartbeat_interval_ms"] = -100

    with pytest.raises(ValueError):
        validate_timeouts(config)


def test_invalid_heartbeat_interval():
    from src.config import load_config, validate_timeouts

    config = load_config("configs/cluster-3.example.json")

    config["heartbeat_interval_ms"] = 1000

    with pytest.raises(ValueError):
        validate_timeouts(config)


def test_invalid_election_range():
    from src.config import load_config, validate_timeouts

    config = load_config("configs/cluster-3.example.json")

    config["election_timeout_min_ms"] = 1000
    config["election_timeout_max_ms"] = 900

    with pytest.raises(ValueError):
        validate_timeouts(config)