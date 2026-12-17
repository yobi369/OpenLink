import ipaddress
import json
import queue
import socket
import subprocess
import sys
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import ExtendedKeyUsageOID, NameOID


def _free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def _write_lab_certificates(directory, peer_ids):
    ca_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    ca_name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "OpenLink runner smoke CA")])
    now = datetime.now(timezone.utc)
    ca_cert = (
        x509.CertificateBuilder()
        .subject_name(ca_name)
        .issuer_name(ca_name)
        .public_key(ca_key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(minutes=1))
        .not_valid_after(now + timedelta(days=2))
        .add_extension(x509.BasicConstraints(ca=True, path_length=1), critical=True)
        .sign(ca_key, hashes.SHA256())
    )
    ca_path = directory / "ca.pem"
    ca_path.write_bytes(ca_cert.public_bytes(serialization.Encoding.PEM))
    result = {}
    for peer_id in peer_ids:
        key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, peer_id)])
        cert = (
            x509.CertificateBuilder()
            .subject_name(name)
            .issuer_name(ca_name)
            .public_key(key.public_key())
            .serial_number(x509.random_serial_number())
            .not_valid_before(now - timedelta(minutes=1))
            .not_valid_after(now + timedelta(days=2))
            .add_extension(x509.BasicConstraints(ca=False, path_length=None), critical=True)
            .add_extension(
                x509.ExtendedKeyUsage([
                    ExtendedKeyUsageOID.SERVER_AUTH,
                    ExtendedKeyUsageOID.CLIENT_AUTH,
                ]),
                critical=False,
            )
            .add_extension(
                x509.SubjectAlternativeName([
                    x509.DNSName("localhost"),
                    x509.IPAddress(ipaddress.ip_address("127.0.0.1")),
                    x509.UniformResourceIdentifier(f"urn:openlink:peer:{peer_id}"),
                ]),
                critical=False,
            )
            .sign(ca_key, hashes.SHA256())
        )
        cert_path = directory / f"{peer_id}.pem"
        key_path = directory / f"{peer_id}-key.pem"
        cert_path.write_bytes(cert.public_bytes(serialization.Encoding.PEM))
        key_path.write_bytes(key.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.TraditionalOpenSSL,
            serialization.NoEncryption(),
        ))
        key_path.chmod(0o600)
        result[peer_id] = (cert_path, key_path)
    return ca_path, result


class _NodeProcess:
    def __init__(self, process):
        self.process = process
        self.events = queue.Queue()
        self.reader = threading.Thread(target=self._read, daemon=True)
        self.reader.start()

    def _read(self):
        for line in self.process.stdout:
            try:
                self.events.put(json.loads(line))
            except json.JSONDecodeError:
                self.events.put({"event": "invalid-json", "line": line})
        self.events.put({"event": "eof"})

    def command(self, document, timeout=5):
        if self.process.poll() is not None:
            raise AssertionError(f"node process exited with {self.process.returncode}")
        self.process.stdin.write(json.dumps(document) + "\n")
        self.process.stdin.flush()
        response = self.events.get(timeout=timeout)
        assert response.get("event") != "eof", "node exited before replying"
        assert response.get("event") != "invalid-json", response
        return response

    def stop(self):
        if self.process.poll() is None:
            self.process.stdin.close()
            try:
                self.process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.process.terminate()
                try:
                    self.process.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    self.process.kill()
                    self.process.wait(timeout=3)


def test_three_runner_processes_elect_commit_and_replicate(tmp_path):
    peer_ids = ("node-a", "node-b", "node-c")
    ca_path, certificates = _write_lab_certificates(tmp_path, peer_ids)
    ports = {peer_id: _free_port() for peer_id in peer_ids}
    nodes = {}
    try:
        for peer_id in peer_ids:
            peers = {
                other: {"host": "localhost", "port": ports[other]}
                for other in peer_ids if other != peer_id
            }
            cert_path, key_path = certificates[peer_id]
            config = {
                "node_id": peer_id,
                "bind_host": "127.0.0.1",
                "bind_port": ports[peer_id],
                "database": str(tmp_path / f"{peer_id}-raft.sqlite3"),
                "ca_file": str(ca_path),
                "certificate_file": str(cert_path),
                "private_key_file": str(key_path),
                "peers": peers,
            }
            config_path = tmp_path / f"{peer_id}.json"
            config_path.write_text(json.dumps(config), encoding="utf-8")
            process = subprocess.Popen(
                [
                    sys.executable, "scripts/run_raft_node.py",
                    "--config", str(config_path),
                ],
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
                text=True,
                bufsize=1,
                cwd=Path(__file__).resolve().parents[1],
            )
            node = _NodeProcess(process)
            nodes[peer_id] = node
            started = node.events.get(timeout=8)
            assert started.get("event") == "started", started

        deadline = time.monotonic() + 12
        leader_id = None
        while time.monotonic() < deadline and leader_id is None:
            statuses = {
                peer_id: node.command({"op": "status"}, timeout=3)
                for peer_id, node in nodes.items()
            }
            leaders = [
                peer_id for peer_id, state in statuses.items()
                if state.get("role") == "leader"
            ]
            if len(leaders) == 1:
                leader_id = leaders[0]
            else:
                time.sleep(0.1)
        assert leader_id is not None, "three runner processes did not elect exactly one leader"

        committed = nodes[leader_id].command({
            "op": "propose",
            "command": {"experiment": "runner-process-smoke", "sequence": 1},
        }, timeout=8)
        assert committed.get("event") == "committed", committed
        target_index = committed["index"]

        deadline = time.monotonic() + 8
        converged = False
        while time.monotonic() < deadline:
            statuses = {
                peer_id: node.command({"op": "status"}, timeout=3)
                for peer_id, node in nodes.items()
            }
            if all(state.get("commit_index", 0) >= target_index for state in statuses.values()):
                converged = True
                break
            time.sleep(0.1)
        assert converged, f"committed entry did not reach all processes: {statuses}"
        assert all(state["member_count"] == 3 and state["majority"] == 2 for state in statuses.values())
    finally:
        for node in nodes.values():
            node.stop()
