import json

import pytest

from scripts.run_raft_node import load_config


def valid_config():
    return {
        "node_id": "node-a",
        "bind_host": "0.0.0.0",
        "bind_port": 7400,
        "database": "/var/lib/openlink/node-a.sqlite3",
        "ca_file": "/etc/openlink/ca.pem",
        "certificate_file": "/etc/openlink/node-a.pem",
        "private_key_file": "/etc/openlink/node-a-key.pem",
        "peers": {
            "node-b": {"host": "node-b.internal", "port": 7400},
            "node-c": {"host": "node-c.internal", "port": 7400},
        },
    }


def test_runner_config_accepts_three_member_node_definition(tmp_path):
    path = tmp_path / "node.json"
    path.write_text(json.dumps(valid_config()), encoding="utf-8")
    assert load_config(path)["node_id"] == "node-a"


@pytest.mark.parametrize(
    ("mutate", "message"),
    [
        (lambda config: config.update(extra="unexpected"), "unexpected"),
        (lambda config: config.update(bind_port=True), "bind_port"),
        (lambda config: config.update(peers={"node-b": {"host": "b", "port": 7400}}), "at least two"),
        (lambda config: config.update(peers={"node-a": {"host": "a", "port": 7400}, "node-b": {"host": "b", "port": 7400}}), "must not include"),
        (lambda config: config.update(peers={"node-b": {"host": "b", "port": 0}, "node-c": {"host": "c", "port": 7400}}), "port"),
    ],
)
def test_runner_config_rejects_unsafe_or_incomplete_definitions(tmp_path, mutate, message):
    config = valid_config()
    mutate(config)
    path = tmp_path / "node.json"
    path.write_text(json.dumps(config), encoding="utf-8")
    with pytest.raises(ValueError, match=message):
        load_config(path)


def test_runner_config_rejects_non_object_json(tmp_path):
    path = tmp_path / "node.json"
    path.write_text("[]", encoding="utf-8")
    with pytest.raises(ValueError, match="JSON object"):
        load_config(path)
