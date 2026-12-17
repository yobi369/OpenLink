import socket
import ssl
import time
import threading
from types import SimpleNamespace
from datetime import datetime, timedelta, timezone

import pytest

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import NameOID

from openlink.raft import NoQuorumError, RaftEntry, RaftNode, SQLiteRaftStorage
from openlink.raft_runtime import PeerAddress, RaftNodeRuntime
from openlink.transport import TLSJSONPeerTransport


def _cluster_ca(tmp_path):
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "OpenLink runtime test CA")])
    now = datetime.now(timezone.utc)
    cert = (
        x509.CertificateBuilder().subject_name(name).issuer_name(name)
        .public_key(key.public_key()).serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(minutes=1))
        .not_valid_after(now + timedelta(days=1))
        .add_extension(x509.BasicConstraints(ca=True, path_length=1), critical=True)
        .sign(key, hashes.SHA256())
    )
    path = tmp_path / "runtime-ca.pem"
    path.write_bytes(cert.public_bytes(serialization.Encoding.PEM))
    return key, name, path


def _node_certificate(tmp_path, peer_id, ca_key, ca_name):
    from cryptography.x509.oid import ExtendedKeyUsageOID

    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, peer_id)])
    now = datetime.now(timezone.utc)
    cert = (
        x509.CertificateBuilder().subject_name(name).issuer_name(ca_name)
        .public_key(key.public_key()).serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(minutes=1))
        .not_valid_after(now + timedelta(days=1))
        .add_extension(x509.BasicConstraints(ca=False, path_length=None), critical=True)
        .add_extension(x509.ExtendedKeyUsage([
            ExtendedKeyUsageOID.SERVER_AUTH, ExtendedKeyUsageOID.CLIENT_AUTH,
        ]), critical=False)
        .add_extension(x509.SubjectAlternativeName([
            x509.DNSName("localhost"),
            x509.UniformResourceIdentifier(f"urn:openlink:peer:{peer_id}"),
        ]), critical=False)
        .sign(ca_key, hashes.SHA256())
    )
    cert_path, key_path = tmp_path / f"{peer_id}.pem", tmp_path / f"{peer_id}-key.pem"
    cert_path.write_bytes(cert.public_bytes(serialization.Encoding.PEM))
    key_path.write_bytes(key.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.TraditionalOpenSSL,
        serialization.NoEncryption(),
    ))
    return cert_path, key_path


def _free_port():
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    return port


def _runtime_set(tmp_path, *, election_timeout=(0.45, 0.75)):
    ids = ("node-a", "node-b", "node-c")
    ca_key, ca_name, ca_path = _cluster_ca(tmp_path)
    certs = {
        peer: _node_certificate(tmp_path, peer, ca_key, ca_name)
        for peer in ids
    }
    ports = {peer: _free_port() for peer in ids}
    runtimes = {}
    for peer in ids:
        client = ssl.create_default_context(cafile=str(ca_path))
        client.load_cert_chain(*map(str, certs[peer]))
        server = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        server.load_cert_chain(*map(str, certs[peer]))
        server.load_verify_locations(cafile=str(ca_path))
        server.verify_mode = ssl.CERT_REQUIRED
        others = set(ids) - {peer}
        transport = TLSJSONPeerTransport(
            peer, client_context=client, server_context=server,
            allowed_peer_ids=others, timeout=0.5,
        )
        addresses = {
            other: PeerAddress("localhost", ports[other])
            for other in others
        }
        node = RaftNode(peer, storage=SQLiteRaftStorage(str(tmp_path / f"{peer}.sqlite")))
        runtimes[peer] = RaftNodeRuntime(
            node, transport, ("127.0.0.1", ports[peer]), addresses,
            election_timeout=election_timeout, heartbeat_interval=0.1,
            random_seed={"node-a": 1, "node-b": 2, "node-c": 3}[peer],
        )
    return runtimes


def _wait_until(predicate, timeout=6.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.025)
    return False


def _leader(runtimes):
    leaders = [runtime for runtime in runtimes.values() if runtime.node.role == "leader"]
    return leaders[0] if len(leaders) == 1 else None


def _stop_all(runtimes):
    for runtime in runtimes.values():
        runtime.stop()
        if runtime.node.storage is not None:
            runtime.node.storage.close()


def test_runtime_backtracks_and_repairs_conflicting_follower_suffix(tmp_path):
    runtimes = _runtime_set(tmp_path)
    try:
        for runtime in runtimes.values():
            runtime.start()
        assert _wait_until(lambda: _leader(runtimes) is not None)
        leader = _leader(runtimes)
        follower_id = next(peer for peer in runtimes if peer != leader.node.node_id)
        follower = runtimes[follower_id]

        # Model a leader with a newer-term entry and a follower retaining an
        # uncommitted suffix from an older term.
        with leader._lock:
            leader.node.current_term = 2
            leader.node.log = [
                RaftEntry(1, 1, b"shared-prefix"),
                RaftEntry(2, 2, b"new-leader-entry"),
            ]
            leader.node.commit_index = 0
            leader.node.role = "leader"
            leader.node.leader_id = leader.node.node_id
            leader._next_index[follower_id] = 3
            leader.node._persist()
        with follower._lock:
            follower.node.current_term = 2
            follower.node.log = [
                RaftEntry(1, 1, b"shared-prefix"),
                RaftEntry(2, 1, b"stale-uncommitted-entry"),
            ]
            follower.node.commit_index = 0
            follower.node._persist()

        acknowledgements = leader.replicate_once()
        assert acknowledgements >= leader.majority
        assert [entry.command for entry in follower.node.log] == [
            b"shared-prefix", b"new-leader-entry",
        ]
        assert follower.node.log[1].term == 2
        assert leader._next_index[follower_id] == 3
    finally:
        _stop_all(runtimes)


def test_three_independent_tls_nodes_elect_replicate_and_commit(tmp_path):
    runtimes = _runtime_set(tmp_path)
    try:
        for runtime in runtimes.values():
            runtime.start()
        assert _wait_until(lambda: _leader(runtimes) is not None)
        leader = _leader(runtimes)
        entry = leader.propose(b"networked-commit-proof")
        assert entry.index == 1
        assert _wait_until(all_nodes_committed(runtimes, entry.index))
        for runtime in runtimes.values():
            assert runtime.node.log[0].command == b"networked-commit-proof"
            assert runtime.node.commit_index == 1
    finally:
        _stop_all(runtimes)


def all_nodes_committed(runtimes, index):
    return lambda: all(
        runtime.node.commit_index >= index
        and len(runtime.node.log) >= index
        for runtime in runtimes.values()
    )


def test_three_node_runtime_elects_replacement_after_leader_stops(tmp_path):
    runtimes = _runtime_set(tmp_path, election_timeout=(0.4, 0.65))
    try:
        for runtime in runtimes.values():
            runtime.start()
        assert _wait_until(lambda: _leader(runtimes) is not None)
        old_leader = _leader(runtimes)
        old_id = old_leader.node.node_id
        old_leader.stop()
        active = {key: value for key, value in runtimes.items() if key != old_id}
        assert _wait_until(lambda: _leader(active) is not None)
        replacement = _leader(active)
        assert replacement.node.node_id != old_id
        entry = replacement.propose(b"after-leader-failure")
        assert entry.index == 1
        assert _wait_until(lambda: all(
            runtime.node.commit_index == 1 for runtime in active.values()
        ))

        # Restart the failed node from its own SQLite state and verify catch-up.
        old_storage = old_leader.node.storage
        old_storage.close()
        old_leader.node.storage = None
        recovered_node = RaftNode(
            old_id, storage=SQLiteRaftStorage(str(tmp_path / f"{old_id}.sqlite")),
        )
        recovered_runtime = RaftNodeRuntime(
            recovered_node, old_leader.transport, old_leader.bind_address,
            old_leader.peers, election_timeout=(0.4, 0.65),
            heartbeat_interval=0.1, random_seed=7,
        )
        runtimes[old_id] = recovered_runtime
        recovered_runtime.start()
        assert _wait_until(lambda: (
            recovered_runtime.node.commit_index == 1
            and len(recovered_runtime.node.log) == 1
        ))
        assert recovered_runtime.node.log[0].command == b"after-leader-failure"
    finally:
        _stop_all(runtimes)


def test_runtime_requires_three_members_and_matching_peer_allowlist(tmp_path):
    ca_key, ca_name, ca_path = _cluster_ca(tmp_path)
    cert, key = _node_certificate(tmp_path, "node-a", ca_key, ca_name)
    client = ssl.create_default_context(cafile=str(ca_path))
    client.load_cert_chain(str(cert), str(key))
    server = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    server.load_cert_chain(str(cert), str(key))
    server.load_verify_locations(cafile=str(ca_path))
    server.verify_mode = ssl.CERT_REQUIRED
    transport = TLSJSONPeerTransport(
        "node-a", client_context=client, server_context=server,
        allowed_peer_ids={"node-b"},
    )
    with pytest.raises(ValueError, match="exactly match"):
        RaftNodeRuntime(
            RaftNode("node-a"), transport, ("127.0.0.1", 0),
            {"node-c": ("localhost", 9003)},
        )
    with pytest.raises(ValueError, match="at least three"):
        RaftNodeRuntime(
            RaftNode("node-a"), transport, ("127.0.0.1", 0),
            {"node-b": ("localhost", 9002)},
        )

    valid_peers = {
        "node-b": ("localhost", 9002),
        "node-c": ("localhost", 9003),
    }
    transport_three = TLSJSONPeerTransport(
        "node-a", client_context=client, server_context=server,
        allowed_peer_ids={"node-b", "node-c"},
    )
    with pytest.raises(ValueError, match="increasing pair"):
        RaftNodeRuntime(
            RaftNode("node-a"), transport_three, ("127.0.0.1", 0),
            valid_peers, election_timeout=(float("nan"), 2.0),
        )
    runtime = RaftNodeRuntime(
        RaftNode("node-a"), transport_three, ("127.0.0.1", 0),
        valid_peers,
    )
    runtime.start()
    runtime.stop()
    with pytest.raises(RuntimeError, match="new runtime instance"):
        runtime.start()


def _process_node_main(peer_id, cert_path, key_path, ca_path, ports, database,
                       commands, statuses):
    import queue

    client = ssl.create_default_context(cafile=ca_path)
    client.load_cert_chain(cert_path, key_path)
    server = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    server.load_cert_chain(cert_path, key_path)
    server.load_verify_locations(cafile=ca_path)
    server.verify_mode = ssl.CERT_REQUIRED
    members = {"node-a", "node-b", "node-c"}
    peers = {
        other: PeerAddress("localhost", ports[other])
        for other in members if other != peer_id
    }
    transport = TLSJSONPeerTransport(
        peer_id, client_context=client, server_context=server,
        allowed_peer_ids=set(peers), timeout=0.5,
    )
    storage = SQLiteRaftStorage(database)
    node = RaftNode(peer_id, storage=storage)
    runtime = RaftNodeRuntime(
        node, transport, ("127.0.0.1", ports[peer_id]), peers,
        election_timeout=(0.55, 0.9), heartbeat_interval=0.12,
        random_seed={"node-a": 11, "node-b": 22, "node-c": 33}[peer_id],
    )
    runtime.start()
    statuses.put({"event": "ready", "node": peer_id})
    try:
        while True:
            try:
                command = commands.get(timeout=0.05)
            except queue.Empty:
                continue
            if command == "stop":
                break
            if command == "snapshot":
                statuses.put({
                    "event": "snapshot", "node": peer_id,
                    "role": node.role, "term": node.current_term,
                    "commit_index": node.commit_index,
                    "log": [entry.command.decode("utf-8") for entry in node.log],
                })
            elif isinstance(command, tuple) and command[0] == "propose":
                try:
                    entry = runtime.propose(command[1])
                    statuses.put({
                        "event": "proposed", "node": peer_id, "index": entry.index,
                    })
                except Exception as exc:
                    statuses.put({
                        "event": "proposal_error", "node": peer_id, "error": str(exc),
                    })
    finally:
        runtime.stop()
        storage.close()
        statuses.put({"event": "stopped", "node": peer_id})


def test_three_raft_nodes_run_in_independent_os_processes_and_restart(tmp_path):
    import multiprocessing
    import queue

    context = multiprocessing.get_context("spawn")
    ids = ("node-a", "node-b", "node-c")
    ca_key, ca_name, ca_path = _cluster_ca(tmp_path)
    certificates = {
        peer: _node_certificate(tmp_path, peer, ca_key, ca_name)
        for peer in ids
    }
    ports = {peer: _free_port() for peer in ids}
    statuses = context.Queue()
    commands = {peer: context.Queue() for peer in ids}
    processes = {}

    def launch(peer):
        cert, key = certificates[peer]
        process = context.Process(
            target=_process_node_main,
            args=(
                peer, str(cert), str(key), str(ca_path), ports,
                str(tmp_path / f"{peer}.process.sqlite"),
                commands[peer], statuses,
            ),
        )
        process.start()
        processes[peer] = process

    def collect_until(predicate, timeout=12.0):
        latest = {}
        events = []
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            for peer in ids:
                if peer in processes and processes[peer].is_alive():
                    commands[peer].put("snapshot")
            try:
                while True:
                    event = statuses.get(timeout=0.1)
                    events.append(event)
                    if event["event"] == "snapshot":
                        latest[event["node"]] = event
                    if predicate(latest, events):
                        return latest, events
            except queue.Empty:
                pass
        return latest, events

    try:
        for peer in ids:
            launch(peer)
        snapshots, events = collect_until(
            lambda latest, seen: (
                len([event for event in seen if event["event"] == "ready"]) == 3
                and len([state for state in latest.values() if state["role"] == "leader"]) == 1
            ),
        )
        leaders = [peer for peer, state in snapshots.items() if state["role"] == "leader"]
        assert len(leaders) == 1
        leader_id = leaders[0]
        commands[leader_id].put(("propose", b"separate-process-proof"))
        snapshots, events = collect_until(
            lambda latest, seen: (
                len([event for event in seen if event["event"] == "proposed"]) >= 1
                and all(latest.get(peer, {}).get("commit_index") == 1 for peer in ids)
            ),
        )
        assert all(snapshots[peer]["log"] == ["separate-process-proof"] for peer in ids)

        commands[leader_id].put("stop")
        processes[leader_id].join(timeout=5)
        assert not processes[leader_id].is_alive()
        remaining = set(ids) - {leader_id}
        snapshots, events = collect_until(
            lambda latest, seen: len([
                peer for peer in remaining
                if latest.get(peer, {}).get("role") == "leader"
            ]) == 1,
        )
        replacement = next(
            peer for peer in remaining if snapshots[peer]["role"] == "leader"
        )
        launch(leader_id)
        snapshots, events = collect_until(
            lambda latest, seen: (
                latest.get(leader_id, {}).get("commit_index") == 1
                and latest.get(leader_id, {}).get("log") == ["separate-process-proof"]
            ),
            timeout=12.0,
        )
        assert snapshots[leader_id]["commit_index"] == 1
        assert snapshots[leader_id]["log"] == ["separate-process-proof"]
        assert processes[replacement].is_alive()
    finally:
        for peer, process in processes.items():
            if process.is_alive():
                commands[peer].put("stop")
                process.join(timeout=5)
                if process.is_alive():
                    process.terminate()
                    process.join(timeout=5)
        for command_queue in commands.values():
            command_queue.close()
        statuses.close()


def test_concurrent_append_cannot_be_committed_by_earlier_quorum(monkeypatch, tmp_path):
    runtimes = _runtime_set(tmp_path)
    try:
        for runtime in runtimes.values():
            runtime.start()
        assert _wait_until(lambda: _leader(runtimes) is not None)
        leader = _leader(runtimes)
        leader.heartbeat_interval = 60.0
        leader._last_heartbeat = time.monotonic()

        with leader._lock:
            first = RaftEntry(1, leader.node.current_term, b"first-proposal")
            leader.node.log.append(first)
            leader.node._persist()

        entered = threading.Event()
        release = threading.Event()
        call_sizes = []
        errors = []

        def delayed_peer_call(peer_id, operation, **kwargs):
            call_sizes.append(len(kwargs["entries"]))
            if not entered.is_set():
                entered.set()
                assert release.wait(3.0)
            return SimpleNamespace(term=leader.node.current_term, success=True)

        monkeypatch.setattr(leader, "_call_peer", delayed_peer_call)

        def replicate():
            try:
                leader.replicate_once()
            except Exception as exc:
                errors.append(exc)

        worker = threading.Thread(target=replicate)
        worker.start()
        assert entered.wait(3.0)

        # A second proposal lands while the first proposal's peer RPC is in flight.
        with leader._lock:
            second = RaftEntry(2, leader.node.current_term, b"second-proposal")
            leader.node.log.append(second)
            leader.node._persist()

        release.set()
        worker.join(timeout=3.0)
        assert not worker.is_alive()
        assert not errors
        assert call_sizes and all(size == 1 for size in call_sizes)
        assert len(leader.node.log) == 2
        assert leader.node.commit_index == 1
    finally:
        _stop_all(runtimes)


def test_isolated_leader_cannot_commit_and_majority_recovers_after_partition(monkeypatch, tmp_path):
    runtimes = _runtime_set(tmp_path, election_timeout=(0.4, 0.65))
    try:
        for runtime in runtimes.values():
            runtime.start()
        assert _wait_until(lambda: _leader(runtimes) is not None)
        isolated = _leader(runtimes)
        isolated_id = isolated.node.node_id
        followers = {
            key: value for key, value in runtimes.items() if key != isolated_id
        }

        original_call_peer = isolated._call_peer
        original_rpc_handler = isolated._rpc_handler

        def deny_outbound(*args, **kwargs):
            raise OSError("injected network partition")

        def deny_inbound(*args, **kwargs):
            raise OSError("injected network partition")

        monkeypatch.setattr(isolated, "_call_peer", deny_outbound)
        monkeypatch.setattr(isolated, "_rpc_handler", deny_inbound)

        assert _wait_until(lambda: _leader(followers) is not None, timeout=5.0)
        replacement = _leader(followers)
        entry = replacement.propose(b"majority-partition-commit")
        assert entry.index == 1
        assert _wait_until(lambda: all(
            runtime.node.commit_index == 1 for runtime in followers.values()
        ))
        assert isolated.node.commit_index == 0

        # Heal both directions. The stale former leader must step down and catch up.
        monkeypatch.setattr(isolated, "_call_peer", original_call_peer)
        monkeypatch.setattr(isolated, "_rpc_handler", original_rpc_handler)
        assert _wait_until(lambda: (
            isolated.node.role == "follower"
            and isolated.node.commit_index == 1
            and len(isolated.node.log) == 1
        ), timeout=6.0)
        assert isolated.node.log[0].command == b"majority-partition-commit"
    finally:
        _stop_all(runtimes)
