import socket
import threading
import time

from openlink.recovery import run_federation_recovery
from openlink.replication import (
    NetworkedCheckpointReplica, NetworkedReplicatedCheckpointStore,
)
from test_recovery import make_message, make_registry, make_topology
from test_raft_runtime import (
    _cluster_ca, _free_port, _node_certificate, _runtime_set,
)




class _TCPFaultProxy:
    """Raw TCP forwarder with a deterministic connection-drop switch."""

    def __init__(self, target_port):
        self.target = ("127.0.0.1", target_port)
        self._blocked = threading.Event()
        self._stop = threading.Event()
        self._connections = set()
        self._threads = set()
        self._lock = threading.RLock()
        self.listener = socket.socket()
        self.listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.listener.bind(("127.0.0.1", 0))
        self.listener.listen()
        self.listener.settimeout(0.2)
        self.port = self.listener.getsockname()[1]
        self._accept_thread = threading.Thread(target=self._accept, daemon=True)
        self._accept_thread.start()

    def block(self):
        self._blocked.set()

    def heal(self):
        self._blocked.clear()

    def _accept(self):
        while not self._stop.is_set():
            try:
                client, _ = self.listener.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            if self._blocked.is_set():
                client.close()
                continue
            worker = threading.Thread(target=self._handle, args=(client,), daemon=True)
            with self._lock:
                self._threads.add(worker)
            worker.start()

    @staticmethod
    def _pipe(source, destination):
        try:
            while True:
                data = source.recv(65536)
                if not data:
                    break
                destination.sendall(data)
        except OSError:
            pass
        try:
            destination.shutdown(socket.SHUT_WR)
        except OSError:
            pass

    def _handle(self, client):
        upstream = None
        try:
            upstream = socket.create_connection(self.target, timeout=2.0)
            client.settimeout(None)
            upstream.settimeout(None)
            with self._lock:
                self._connections.update((client, upstream))
            left = threading.Thread(target=self._pipe, args=(client, upstream), daemon=True)
            right = threading.Thread(target=self._pipe, args=(upstream, client), daemon=True)
            left.start()
            right.start()
            left.join(timeout=5.0)
            right.join(timeout=5.0)
        except OSError:
            pass
        finally:
            for connection in (client, upstream):
                if connection is not None:
                    try:
                        connection.close()
                    except OSError:
                        pass
            with self._lock:
                self._connections.discard(client)
                if upstream is not None:
                    self._connections.discard(upstream)
                self._threads.discard(threading.current_thread())

    def close(self):
        self._stop.set()
        try:
            self.listener.close()
        except OSError:
            pass
        with self._lock:
            for connection in tuple(self._connections):
                try:
                    connection.close()
                except OSError:
                    pass
        self._accept_thread.join(timeout=2.0)
        with self._lock:
            threads = tuple(self._threads)
        for thread in threads:
            thread.join(timeout=2.0)

def checkpoint(step=None):
    kwargs = {"max_step": step} if step is not None else {}
    return run_federation_recovery(
        make_topology(), make_registry(), make_message(), **kwargs,
    ).checkpoint


def checkpoint_paths(tmp_path):
    return {
        node: tmp_path / f"{node}-networked-checkpoints.sqlite3"
        for node in ("node-a", "node-b", "node-c")
    }


def test_networked_checkpoint_state_machine_applies_committed_entries_per_node(tmp_path):
    runtimes = _runtime_set(tmp_path)
    with NetworkedReplicatedCheckpointStore(
        runtimes, checkpoint_database_paths=checkpoint_paths(tmp_path),
    ) as replicated:
        leader = replicated.wait_for_leader()
        assert replicated.leader_id == leader

        assert replicated.save(
            checkpoint(1), expected_version=None, event_cursor=0,
            event_schedule_hash="a" * 64,
        ) == 1
        assert replicated.wait_for_commit(1, require_all=True, timeout=8) == 3

        for node_id in runtimes:
            state = replicated.load(node_id, "recovery-001")
            assert state is not None
            assert state.version == 1
            assert state.event_schedule_hash == "a" * 64
            assert state.checkpoint == checkpoint(1)

        replicated.accept_authenticated_schedule("operator-a", 1, "b" * 64)
        assert replicated.wait_for_commit(2, require_all=True, timeout=8) == 3
        assert all(
            replicated.stores[node_id].has_authenticated_schedule(
                "operator-a", 1, "b" * 64,
            )
            for node_id in runtimes
        )

        assert replicated.save(
            checkpoint(2), expected_version=1, event_cursor=1,
            event_schedule_hash="a" * 64,
        ) == 2
        assert replicated.wait_for_commit(3, require_all=True, timeout=8) == 3
        assert all(
            replicated.load(node_id, "recovery-001").version == 2
            for node_id in runtimes
        )


def test_networked_checkpoint_outbox_is_applied_only_after_quorum_commit(tmp_path):
    runtimes = _runtime_set(tmp_path)
    delivered = checkpoint()
    with NetworkedReplicatedCheckpointStore(
        runtimes, checkpoint_database_paths=checkpoint_paths(tmp_path),
    ) as replicated:
        replicated.wait_for_leader()
        replicated.save(
            delivered, expected_version=None, delivered=True,
            outbox_destination="domain-c",
            protected_outbox_payload=b"encrypted-networked-payload",
            outbox_idempotency_key=delivered.message_id,
        )
        assert replicated.wait_for_commit(1, require_all=True, timeout=8) == 3
        for node_id in runtimes:
            assert replicated.load(node_id, delivered.message_id).delivered
            assert replicated.stores[node_id].outbox_status(delivered.message_id) == "pending"


def test_networked_checkpoint_state_replays_after_node_restart(tmp_path):
    paths = checkpoint_paths(tmp_path)
    first_runtimes = _runtime_set(tmp_path)
    with NetworkedReplicatedCheckpointStore(
        first_runtimes, checkpoint_database_paths=paths,
    ) as replicated:
        replicated.wait_for_leader()
        replicated.save(checkpoint(1), expected_version=None, event_cursor=0)
        assert replicated.wait_for_commit(1, require_all=True, timeout=8) == 3

    restarted_runtimes = _runtime_set(tmp_path)
    with NetworkedReplicatedCheckpointStore(
        restarted_runtimes, checkpoint_database_paths=paths,
    ) as restarted:
        restarted.wait_for_leader(timeout=8)
        assert restarted.wait_for_commit(1, require_all=True, timeout=8) == 3
        assert all(
            restarted.load(node_id, "recovery-001").version == 1
            for node_id in restarted_runtimes
        )


def test_networked_checkpoint_state_machine_continues_after_leader_stops(tmp_path):
    runtimes = _runtime_set(tmp_path)
    replicated = NetworkedReplicatedCheckpointStore(
        runtimes, checkpoint_database_paths=checkpoint_paths(tmp_path),
    )
    try:
        replicated.start()
        old_leader_id = replicated.wait_for_leader()
        replicated.save(checkpoint(1), expected_version=None, event_cursor=0)
        assert replicated.wait_for_commit(1, require_all=True, timeout=8) == 3

        # Stop the former leader process; the remaining two nodes retain quorum.
        replicated.runtimes[old_leader_id].stop()
        new_leader_id = replicated.wait_for_leader(timeout=8)
        assert new_leader_id != old_leader_id
        assert replicated.save(checkpoint(2), expected_version=1, event_cursor=1) == 2
        assert replicated.wait_for_commit(2, require_all=False, timeout=8) == 2

        for node_id in set(runtimes) - {old_leader_id}:
            state = replicated.load(node_id, "recovery-001")
            assert state.version == 2
            assert state.checkpoint == checkpoint(2)
    finally:
        replicated.close()


def test_networked_outbox_operations_require_one_observable_leader(tmp_path):
    runtimes = _runtime_set(tmp_path)
    replicated = NetworkedReplicatedCheckpointStore(
        runtimes, checkpoint_database_paths=checkpoint_paths(tmp_path),
    )
    try:
        import pytest

        with pytest.raises(RuntimeError, match="single observable Raft leader"):
            replicated.claim_outbox("worker-a")
        with pytest.raises(RuntimeError, match="started and open"):
            replicated.save(checkpoint(1), expected_version=None)
    finally:
        replicated.close()


def _process_checkpoint_replica(
    peer_id, cert_path, key_path, ca_path, ports, peer_ports, raft_database,
    checkpoint_database, commands, statuses,
):
    import queue
    import ssl

    from openlink.raft import RaftNode, SQLiteRaftStorage
    from openlink.raft_runtime import PeerAddress, RaftNodeRuntime
    from openlink.transport import TLSJSONPeerTransport

    client = ssl.create_default_context(cafile=ca_path)
    client.load_cert_chain(cert_path, key_path)
    server = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    server.load_cert_chain(cert_path, key_path)
    server.load_verify_locations(cafile=ca_path)
    server.verify_mode = ssl.CERT_REQUIRED
    members = {"node-a", "node-b", "node-c"}
    peers = {
        other: PeerAddress("localhost", peer_ports[other])
        for other in members if other != peer_id
    }
    transport = TLSJSONPeerTransport(
        peer_id, client_context=client, server_context=server,
        allowed_peer_ids=set(peers), timeout=0.6,
    )
    node = RaftNode(peer_id, storage=SQLiteRaftStorage(raft_database))
    runtime = RaftNodeRuntime(
        node, transport, ("127.0.0.1", ports[peer_id]), peers,
        election_timeout=(0.6, 0.9), heartbeat_interval=0.12,
        random_seed={"node-a": 11, "node-b": 22, "node-c": 33}[peer_id],
    )
    replica = NetworkedCheckpointReplica(
        runtime, checkpoint_database_path=checkpoint_database,
    )
    replica.start()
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
                with runtime._lock:
                    role = node.role
                    term = node.current_term
                    commit_index = node.commit_index
                state = replica.load("recovery-001")
                statuses.put({
                    "event": "snapshot", "node": peer_id, "role": role,
                    "term": term, "commit_index": commit_index,
                    "state_version": state.version if state else None,
                })
            elif isinstance(command, tuple) and command[0] == "save":
                try:
                    version = replica.save(
                        command[1], expected_version=command[2],
                        event_cursor=command[3],
                    )
                    statuses.put({
                        "event": "save_result", "node": peer_id, "version": version,
                    })
                except Exception as exc:
                    statuses.put({
                        "event": "save_error", "node": peer_id, "error": str(exc),
                    })
    finally:
        replica.close()
        statuses.put({"event": "stopped", "node": peer_id})


def test_process_local_checkpoint_replicas_apply_state_across_failover_and_restart(tmp_path):
    import multiprocessing
    import queue
    import time

    context = multiprocessing.get_context("spawn")
    ids = ("node-a", "node-b", "node-c")
    ca_key, ca_name, ca_path = _cluster_ca(tmp_path)
    certificates = {
        peer: _node_certificate(tmp_path, peer, ca_key, ca_name)
        for peer in ids
    }
    ports = {peer: _free_port() for peer in ids}
    proxies = {}
    peer_ports = {peer: {} for peer in ids}
    for source in ids:
        for destination in ids:
            if source == destination:
                continue
            proxy = _TCPFaultProxy(ports[destination])
            proxies[(source, destination)] = proxy
            peer_ports[source][destination] = proxy.port
    statuses = context.Queue()
    commands = {peer: context.Queue() for peer in ids}
    processes = {}

    def launch(peer):
        cert, key = certificates[peer]
        process = context.Process(
            target=_process_checkpoint_replica,
            args=(
                peer, str(cert), str(key), str(ca_path), ports, peer_ports[peer],
                str(tmp_path / f"{peer}-process-raft.sqlite"),
                str(tmp_path / f"{peer}-process-checkpoint.sqlite"),
                commands[peer], statuses,
            ),
        )
        process.start()
        processes[peer] = process

    def collect_until(predicate, timeout=12.0, active=None):
        active_ids = set(active or ids)
        latest = {}
        events = []
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            for peer in active_ids:
                process = processes.get(peer)
                if process is not None and process.is_alive():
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
        raise AssertionError(f"timed out waiting for process checkpoint condition: {latest}")

    try:
        for peer in ids:
            launch(peer)
        snapshots, events = collect_until(
            lambda latest, seen: (
                len([event for event in seen if event["event"] == "ready"]) >= 3
                and len([
                    peer for peer in ids
                    if latest.get(peer, {}).get("role") == "leader"
                ]) == 1
            ),
        )
        leader_id = next(
            peer for peer in ids if snapshots[peer]["role"] == "leader"
        )
        commands[leader_id].put(("save", checkpoint(1), None, 0))
        snapshots, events = collect_until(
            lambda latest, seen: (
                any(event["event"] == "save_result" for event in seen)
                and all(
                    latest.get(peer, {}).get("state_version") == 1
                    and latest.get(peer, {}).get("commit_index", 0) >= 1
                    for peer in ids
                )
            ),
        )
        assert all(snapshots[peer]["state_version"] == 1 for peer in ids)

        # Drop all TCP paths to/from the leader, keeping the follower pair connected.
        for (source, destination), proxy in proxies.items():
            if source == leader_id or destination == leader_id:
                proxy.block()
        commands[leader_id].put(("save", checkpoint(2), 1, 1))
        _, events = collect_until(
            lambda latest, seen: any(
                event["event"] == "save_error" and event["node"] == leader_id
                for event in seen
            ),
        )
        assert any(
            event["event"] == "save_error" and event["node"] == leader_id
            for event in events
        )

        remaining = set(ids) - {leader_id}
        snapshots, events = collect_until(
            lambda latest, seen: len([
                peer for peer in remaining
                if latest.get(peer, {}).get("role") == "leader"
            ]) == 1,
            active=remaining,
        )
        replacement_id = next(
            peer for peer in remaining if snapshots[peer]["role"] == "leader"
        )
        commands[replacement_id].put(("save", checkpoint(2), 1, 1))
        snapshots, events = collect_until(
            lambda latest, seen: (
                any(
                    event["event"] == "save_result" and event["version"] == 2
                    for event in seen
                )
                and all(
                    latest.get(peer, {}).get("state_version") == 2
                    and latest.get(peer, {}).get("commit_index", 0) >= 2
                    for peer in remaining
                )
            ),
            active=remaining,
        )
        assert all(snapshots[peer]["state_version"] == 2 for peer in remaining)

        # Heal real TCP paths; the former leader must reject its stale suffix and catch up.
        for proxy in proxies.values():
            proxy.heal()
        snapshots, events = collect_until(
            lambda latest, seen: all(
                latest.get(peer, {}).get("state_version") == 2
                and latest.get(peer, {}).get("commit_index", 0) >= 2
                for peer in ids
            ),
        )
        assert snapshots[leader_id]["state_version"] == 2

        # Restart the healed former leader using its original SQLite volumes.
        commands[leader_id].put("stop")
        processes[leader_id].join(timeout=8)
        assert not processes[leader_id].is_alive()
        launch(leader_id)
        snapshots, events = collect_until(
            lambda latest, seen: (
                any(event["event"] == "ready" and event["node"] == leader_id for event in seen)
                and latest.get(leader_id, {}).get("state_version") == 2
                and latest.get(leader_id, {}).get("commit_index", 0) >= 2
            ),
        )
        assert snapshots[leader_id]["state_version"] == 2
        assert all(processes[peer].is_alive() for peer in ids)
    finally:
        for peer, process in processes.items():
            if process.is_alive():
                commands[peer].put("stop")
                process.join(timeout=8)
                if process.is_alive():
                    process.terminate()
                    process.join(timeout=5)
        for proxy in proxies.values():
            proxy.close()
        for command_queue in commands.values():
            command_queue.close()
        statuses.close()
