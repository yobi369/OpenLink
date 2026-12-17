#!/usr/bin/env python3
"""Run one OpenLink Raft node from a small, auditable JSON configuration.

This is an experimental operations harness, not a production daemon. It exposes
only a local stdin/stdout control loop; peer traffic uses the existing mTLS RPC.
"""
from __future__ import annotations

import argparse
import json
import queue
import signal
import ssl
import sys
import threading
from pathlib import Path
from typing import Any

from openlink.raft import RaftNode, SQLiteRaftStorage
from openlink.raft_runtime import PeerAddress, RaftNodeRuntime
from openlink.transport import TLSJSONPeerTransport


def _required_string(value: Any, name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{name} must be a non-empty string")
    return value


def load_config(path: Path) -> dict[str, Any]:
    try:
        config = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ValueError(f"cannot read JSON config: {exc}") from exc
    if not isinstance(config, dict):
        raise ValueError("config root must be a JSON object")
    required = {
        "node_id", "bind_host", "bind_port", "database",
        "ca_file", "certificate_file", "private_key_file", "peers",
    }
    if set(config) != required:
        missing = sorted(required - set(config))
        extra = sorted(set(config) - required)
        raise ValueError(f"config keys mismatch; missing={missing}, unexpected={extra}")
    _required_string(config["node_id"], "node_id")
    _required_string(config["bind_host"], "bind_host")
    if isinstance(config["bind_port"], bool) or not isinstance(config["bind_port"], int) or not 1 <= config["bind_port"] <= 65535:
        raise ValueError("bind_port must be an integer between 1 and 65535")
    for key in ("database", "ca_file", "certificate_file", "private_key_file"):
        _required_string(config[key], key)
    peers = config["peers"]
    if not isinstance(peers, dict) or len(peers) < 2:
        raise ValueError("peers must contain at least two remote cluster members")
    for peer_id, address in peers.items():
        _required_string(peer_id, "peer ID")
        if not isinstance(address, dict) or set(address) != {"host", "port"}:
            raise ValueError(f"peer {peer_id!r} must contain exactly host and port")
        _required_string(address["host"], f"peer {peer_id} host")
        if isinstance(address["port"], bool) or not isinstance(address["port"], int) or not 1 <= address["port"] <= 65535:
            raise ValueError(f"peer {peer_id} port must be between 1 and 65535")
    if config["node_id"] in peers:
        raise ValueError("peers must not include the local node")
    return config


def status(runtime: RaftNodeRuntime) -> dict[str, Any]:
    node = runtime.node
    return {
        "event": "status",
        "node_id": node.node_id,
        "role": node.role,
        "term": node.current_term,
        "leader_id": node.leader_id,
        "commit_index": node.commit_index,
        "last_log_index": len(node.log),
        "member_count": len(runtime.members),
        "majority": runtime.majority,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True, type=Path)
    args = parser.parse_args()

    config = load_config(args.config)
    ca_file = str(Path(config["ca_file"]).expanduser())
    cert_file = str(Path(config["certificate_file"]).expanduser())
    key_file = str(Path(config["private_key_file"]).expanduser())

    client_tls = ssl.create_default_context(ssl.Purpose.SERVER_AUTH, cafile=ca_file)
    client_tls.load_cert_chain(certfile=cert_file, keyfile=key_file)
    server_tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    server_tls.load_cert_chain(certfile=cert_file, keyfile=key_file)
    server_tls.load_verify_locations(cafile=ca_file)
    server_tls.verify_mode = ssl.CERT_REQUIRED

    peer_addresses = {
        peer_id: PeerAddress(address["host"], address["port"])
        for peer_id, address in config["peers"].items()
    }
    transport = TLSJSONPeerTransport(
        config["node_id"],
        client_context=client_tls,
        server_context=server_tls,
        allowed_peer_ids=set(peer_addresses),
    )
    database = Path(config["database"]).expanduser()
    database.parent.mkdir(parents=True, exist_ok=True)
    storage = SQLiteRaftStorage(str(database))
    node = RaftNode(config["node_id"], storage=storage)
    runtime = RaftNodeRuntime(
        node,
        transport,
        (config["bind_host"], config["bind_port"]),
        peer_addresses,
    )
    stopped = threading.Event()

    def request_stop(_signum: int, _frame: Any) -> None:
        stopped.set()

    signal.signal(signal.SIGINT, request_stop)
    signal.signal(signal.SIGTERM, request_stop)
    try:
        runtime.start()
        print(json.dumps({"event": "started", **status(runtime)}, sort_keys=True), flush=True)
        commands: queue.Queue[str | None] = queue.Queue()

        def read_commands() -> None:
            for line in sys.stdin:
                commands.put(line)
            commands.put(None)

        threading.Thread(target=read_commands, name="openlink-local-control", daemon=True).start()
        while not stopped.is_set():
            try:
                raw = commands.get(timeout=0.25)
            except queue.Empty:
                continue
            if raw is None:
                break
            try:
                request = json.loads(raw)
                if not isinstance(request, dict) or request.get("op") not in {"status", "propose"}:
                    raise ValueError("send a JSON object with op=status or op=propose")
                if request["op"] == "status":
                    response = status(runtime)
                else:
                    if set(request) != {"op", "command"} or not isinstance(request["command"], dict):
                        raise ValueError("propose requires exactly one object-valued command")
                    payload = json.dumps(
                        request["command"], sort_keys=True, separators=(",", ":"), allow_nan=False,
                    ).encode("utf-8")
                    entry = runtime.propose(payload)
                    response = {
                        **status(runtime),
                        "event": "committed",
                        "node_id": node.node_id,
                        "index": entry.index,
                        "term": entry.term,
                        "command": request["command"],
                    }
                print(json.dumps(response, sort_keys=True, allow_nan=False), flush=True)
            except Exception as exc:  # keep the control loop alive after a rejected request
                print(json.dumps({"event": "error", "error": str(exc)}, sort_keys=True), flush=True)
    finally:
        runtime.stop()
        storage.close()
        print(json.dumps({"event": "stopped", "node_id": node.node_id}), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
