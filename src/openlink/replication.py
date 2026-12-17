"""Replicated checkpoint state machine driven by the Raft research cluster.

Each simulated replica owns an independent Raft SQLite database and an
independent SQLiteCheckpointStore. Committed log commands are applied locally
and idempotently. The transport remains in-memory; this is not multi-host service
code.
"""
from __future__ import annotations

import base64
import json
import math
import time
import threading
from pathlib import Path
from typing import Mapping

from .raft import NotLeaderError, RaftCluster
from .raft_runtime import RaftNodeRuntime
from .recovery import RecoveryCheckpoint
from .storage import SQLiteCheckpointStore, _decode, _encode


class ReplicatedStateDivergenceError(RuntimeError):
    """A replica's local checkpoint does not match its committed Raft log."""


class ReplicatedCheckpointStore:
    """Replicate checkpoint snapshots through a majority-committed Raft log."""

    def __init__(
        self,
        node_ids: tuple[str, ...],
        *,
        raft_database_paths: Mapping[str, str | Path],
        checkpoint_database_paths: Mapping[str, str | Path],
    ) -> None:
        expected = set(node_ids)
        if set(raft_database_paths) != expected or set(checkpoint_database_paths) != expected:
            raise ValueError("each node requires one independent Raft and checkpoint database")
        self.cluster = RaftCluster(
            node_ids, storage_paths={key: str(value) for key, value in raft_database_paths.items()},
        )
        self.stores = {
            key: SQLiteCheckpointStore(value) for key, value in checkpoint_database_paths.items()
        }

    def close(self) -> None:
        for store in self.stores.values():
            store.close()
        self.cluster.close()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, traceback):
        self.close()

    def elect(self, node_id: str) -> str:
        leader = self.cluster.elect(node_id)
        self.cluster.synchronize()
        self._apply_committed()
        return leader

    def set_partitions(self, groups: tuple[tuple[str, ...], ...]) -> None:
        self.cluster.set_partitions(groups)

    def heal(self) -> None:
        self.cluster.heal()

    def load(self, message_id_or_node_id: str, message_id: str | None = None):
        """Load from the active leader, or specify a node ID for replica inspection."""
        if message_id is None:
            selected = self.cluster.leader_id or next(iter(self.stores))
            selected_message_id = message_id_or_node_id
        else:
            selected = message_id_or_node_id
            selected_message_id = message_id
        return self.stores[selected].load(selected_message_id)

    def has_authenticated_schedule(
        self, producer_id: str, sequence: int, schedule_digest: str
    ) -> bool:
        selected = self.cluster.leader_id or next(iter(self.stores))
        return self.stores[selected].has_authenticated_schedule(
            producer_id, sequence, schedule_digest,
        )

    def accept_authenticated_schedule(
        self, producer_id: str, sequence: int, schedule_digest: str
    ) -> None:
        if self.cluster.leader_id is None:
            raise RuntimeError("a Raft leader must be elected before accepting a signed schedule")
        selected = self.cluster.leader_id
        if self.stores[selected].has_authenticated_schedule(
            producer_id, sequence, schedule_digest,
        ):
            return
        self.stores[selected].validate_authenticated_schedule(
            producer_id, sequence, schedule_digest,
        )
        command = json.dumps({
            "schema": "openlink.producer-sequence.v1",
            "producer_id": producer_id,
            "sequence": sequence,
            "schedule_digest": schedule_digest,
        }, sort_keys=True, separators=(",", ":")).encode("utf-8")
        self.cluster.propose(command)
        self._apply_committed()

    def is_delivered(self, message_id: str) -> bool:
        selected = self.cluster.leader_id or next(iter(self.stores))
        return self.stores[selected].is_delivered(message_id)

    def claim_outbox(self, *args, **kwargs):
        selected = self.cluster.leader_id or next(iter(self.stores))
        return self.stores[selected].claim_outbox(*args, **kwargs)

    def acknowledge_outbox(self, *args, **kwargs):
        selected = self.cluster.leader_id or next(iter(self.stores))
        return self.stores[selected].acknowledge_outbox(*args, **kwargs)

    def release_outbox(self, *args, **kwargs):
        selected = self.cluster.leader_id or next(iter(self.stores))
        return self.stores[selected].release_outbox(*args, **kwargs)

    def outbox_status(self, message_id: str):
        selected = self.cluster.leader_id or next(iter(self.stores))
        return self.stores[selected].outbox_status(message_id)

    def _command(
        self,
        checkpoint: RecoveryCheckpoint,
        expected_version: int | None,
        event_cursor: int,
        delivered: bool,
        event_schedule_hash: str | None,
        outbox_destination: str | None,
        protected_outbox_payload: bytes | None,
        outbox_idempotency_key: str | None,
    ) -> bytes:
        target_version = 1 if expected_version is None else expected_version + 1
        document = {
            "schema": "openlink.checkpoint-command.v1",
            "message_id": checkpoint.message_id,
            "expected_version": expected_version,
            "target_version": target_version,
            "checkpoint_json": _encode(checkpoint),
            "event_cursor": event_cursor,
            "delivered": delivered,
            "event_schedule_hash": event_schedule_hash,
            "outbox_destination": outbox_destination,
            "protected_outbox_payload": (
                base64.b64encode(protected_outbox_payload).decode("ascii")
                if protected_outbox_payload is not None else None
            ),
            "outbox_idempotency_key": outbox_idempotency_key,
        }
        return json.dumps(document, sort_keys=True, separators=(",", ":")).encode("utf-8")

    def _apply_entries(self, node_id: str, entries) -> int:
        store = self.stores[node_id]
        applied = 0
        for entry in entries:
            try:
                command = json.loads(entry.command)
                if command["schema"] == "openlink.producer-sequence.v1":
                    store.accept_authenticated_schedule(
                        command["producer_id"], command["sequence"],
                        command["schedule_digest"],
                    )
                    applied += 1
                    continue
                if command["schema"] != "openlink.checkpoint-command.v1":
                    raise ValueError("unknown command schema")
                checkpoint = _decode(command["checkpoint_json"])
                message_id = command["message_id"]
                target_version = command["target_version"]
                expected_version = command["expected_version"]
                if checkpoint.message_id != message_id:
                    raise ValueError("checkpoint message ID mismatch")
                current = store.load(message_id)
                current_version = current.version if current else None
                if current_version is not None and current_version > target_version:
                    continue
                if current_version == target_version:
                    inconsistent = (
                        _encode(current.checkpoint) != command["checkpoint_json"]
                        or current.event_cursor != command["event_cursor"]
                        or current.event_schedule_hash != command["event_schedule_hash"]
                        or current.delivered != command["delivered"]
                    )
                    if command["outbox_idempotency_key"] is not None:
                        inconsistent = inconsistent or (
                            store.outbox_status(message_id) is None
                        )
                    if inconsistent:
                        raise ReplicatedStateDivergenceError(
                            f"{node_id} checkpoint differs from committed log at entry {entry.index}"
                        )
                    continue
                if current_version != expected_version:
                    raise ReplicatedStateDivergenceError(
                        f"{node_id} expected checkpoint version {expected_version}, "
                        f"found {current_version}"
                    )
                protected = command["protected_outbox_payload"]
                protected_bytes = base64.b64decode(protected, validate=True) if protected else None
                store.save(
                    checkpoint,
                    expected_version=expected_version,
                    event_cursor=command["event_cursor"],
                    delivered=command["delivered"],
                    event_schedule_hash=command["event_schedule_hash"],
                    outbox_destination=command["outbox_destination"],
                    protected_outbox_payload=protected_bytes,
                    outbox_idempotency_key=command["outbox_idempotency_key"],
                )
                applied += 1
            except ReplicatedStateDivergenceError:
                raise
            except (KeyError, TypeError, ValueError, json.JSONDecodeError) as exc:
                raise ReplicatedStateDivergenceError(
                    f"invalid committed checkpoint command at log entry {entry.index}"
                ) from exc
        return applied

    def _apply_committed(self) -> int:
        applied = 0
        for node_id in self.cluster.nodes:
            applied += self._apply_entries(
                node_id, self.cluster.committed_entries(node_id),
            )
        return applied

    def synchronize(self) -> int:
        """Catch up reachable replicas and apply their committed checkpoint commands."""
        self.cluster.synchronize()
        return self._apply_committed()

    def save(
        self,
        checkpoint: RecoveryCheckpoint,
        *,
        expected_version: int | None,
        event_cursor: int = 0,
        delivered: bool = False,
        event_schedule_hash: str | None = None,
        outbox_destination: str | None = None,
        protected_outbox_payload: bytes | None = None,
        outbox_idempotency_key: str | None = None,
    ) -> int:
        """Commit a checkpoint command to a quorum, then apply it to reachable replicas."""
        leader_id = self.cluster.leader_id
        if leader_id is None:
            raise RuntimeError("a Raft leader must be elected before replicated save")
        if not isinstance(checkpoint, RecoveryCheckpoint):
            raise TypeError("checkpoint must be a RecoveryCheckpoint")
        if expected_version is not None and (
            isinstance(expected_version, bool) or not isinstance(expected_version, int)
            or expected_version < 1
        ):
            raise ValueError("expected_version must be a positive integer or None")
        if isinstance(event_cursor, bool) or not isinstance(event_cursor, int) or event_cursor < 0:
            raise ValueError("event_cursor must be a non-negative integer")
        if not isinstance(delivered, bool):
            raise TypeError("delivered must be boolean")
        if event_schedule_hash is not None and (
            not isinstance(event_schedule_hash, str) or len(event_schedule_hash) != 64
            or any(char not in "0123456789abcdef" for char in event_schedule_hash)
        ):
            raise ValueError("event_schedule_hash must be a lowercase SHA-256 hex digest")
        if delivered and checkpoint.current_node not in checkpoint.completed_nodes:
            raise ValueError("delivered checkpoint must include its current node")
        outbox_values = (outbox_destination, protected_outbox_payload, outbox_idempotency_key)
        if any(value is not None for value in outbox_values):
            if not delivered:
                raise ValueError("outbox handoff can only be committed with a delivered checkpoint")
            if not isinstance(outbox_destination, str) or not outbox_destination.strip():
                raise ValueError("outbox_destination must not be empty")
            if not isinstance(protected_outbox_payload, bytes) or not protected_outbox_payload:
                raise ValueError("protected_outbox_payload must be non-empty bytes")
            if not isinstance(outbox_idempotency_key, str) or not outbox_idempotency_key.strip():
                raise ValueError("outbox_idempotency_key must not be empty")
        leader_state = self.stores[leader_id].load(checkpoint.message_id)
        leader_version = leader_state.version if leader_state else None
        if leader_version != expected_version:
            raise ReplicatedStateDivergenceError(
                f"leader checkpoint version is {leader_version}, expected {expected_version}"
            )
        command = self._command(
            checkpoint, expected_version, event_cursor, delivered, event_schedule_hash,
            outbox_destination, protected_outbox_payload, outbox_idempotency_key,
        )
        self.cluster.propose(command)
        self._apply_committed()
        return 1 if expected_version is None else expected_version + 1


class NetworkedReplicatedCheckpointStore(ReplicatedCheckpointStore):
    """Apply committed networked Raft entries to one local checkpoint DB per node.

    The store takes ownership of the supplied runtimes and closes their Raft
    storage and local checkpoint stores when closed. Each runtime must be
    configured for the same fixed cluster membership and authenticated peers.
    """

    def __init__(
        self,
        runtimes: Mapping[str, RaftNodeRuntime],
        *,
        checkpoint_database_paths: Mapping[str, str | Path],
    ) -> None:
        if not isinstance(runtimes, Mapping) or len(runtimes) < 3:
            raise ValueError("networked checkpoint replication requires at least three runtimes")
        expected = set(runtimes)
        if set(checkpoint_database_paths) != expected:
            raise ValueError("each runtime requires one independent checkpoint database")
        for node_id, runtime in runtimes.items():
            if not isinstance(runtime, RaftNodeRuntime):
                raise TypeError("runtimes must map node IDs to RaftNodeRuntime instances")
            if runtime.node.node_id != node_id or set(runtime.members) != expected:
                raise ValueError("runtime IDs and fixed membership must match the runtime map")
            if runtime._started_once:
                raise ValueError("runtimes must not be started before store construction")
        self.runtimes = dict(runtimes)
        self.stores = {
            key: SQLiteCheckpointStore(value)
            for key, value in checkpoint_database_paths.items()
        }
        self._started = False
        self._closed = False
        self._apply_locks = {node_id: threading.RLock() for node_id in expected}
        self._proposal_lock = threading.RLock()
        self.majority = len(expected) // 2 + 1

    @property
    def leader_id(self) -> str | None:
        leaders = []
        for node_id, runtime in self.runtimes.items():
            with runtime._lock:
                if runtime.node.role == "leader":
                    leaders.append(node_id)
        return leaders[0] if len(leaders) == 1 else None

    def start(self) -> dict[str, tuple[str, int]]:
        if self._closed:
            raise RuntimeError("networked checkpoint store is closed")
        if self._started:
            raise RuntimeError("networked checkpoint store is already started")
        started = []
        addresses = {}
        try:
            for node_id, runtime in self.runtimes.items():
                addresses[node_id] = runtime.start()
                started.append(runtime)
        except Exception:
            for runtime in started:
                runtime.stop()
            self.close()
            raise
        self._started = True
        return addresses

    def wait_for_leader(self, timeout: float = 10.0) -> str:
        if not self._started or self._closed:
            raise RuntimeError("networked checkpoint store must be started and open")
        if (
            isinstance(timeout, bool) or not isinstance(timeout, (int, float))
            or not math.isfinite(timeout) or timeout <= 0
        ):
            raise ValueError("timeout must be a finite positive number of seconds")
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            leader = self.leader_id
            if leader is not None:
                return leader
            time.sleep(0.025)
        raise TimeoutError("networked Raft cluster did not converge to one observable leader")

    def close(self) -> None:
        if self._closed:
            return
        for runtime in self.runtimes.values():
            runtime.stop()
        for store in self.stores.values():
            store.close()
        for runtime in self.runtimes.values():
            if runtime.node.storage is not None:
                runtime.node.storage.close()
        self._closed = True

    def __enter__(self):
        self.start()
        return self

    def __exit__(self, exc_type, exc, traceback):
        self.close()

    def _selected_node(self) -> str:
        return self.leader_id or next(iter(self.stores))

    def _require_leader_id(self) -> str:
        leader_id = self.leader_id
        if leader_id is None:
            raise RuntimeError("a single observable Raft leader is required")
        return leader_id

    def load(self, message_id_or_node_id: str, message_id: str | None = None):
        if message_id is None:
            selected = self._selected_node()
            selected_message_id = message_id_or_node_id
        else:
            selected = message_id_or_node_id
            selected_message_id = message_id
        return self.stores[selected].load(selected_message_id)

    def has_authenticated_schedule(
        self, producer_id: str, sequence: int, schedule_digest: str
    ) -> bool:
        return self.stores[self._selected_node()].has_authenticated_schedule(
            producer_id, sequence, schedule_digest,
        )

    def accept_authenticated_schedule(
        self, producer_id: str, sequence: int, schedule_digest: str
    ) -> None:
        with self._proposal_lock:
            self._accept_authenticated_schedule_locked(producer_id, sequence, schedule_digest)

    def _accept_authenticated_schedule_locked(
        self, producer_id: str, sequence: int, schedule_digest: str
    ) -> None:
        if not self._started or self._closed:
            raise RuntimeError("networked checkpoint store must be started and open")
        leader_id = self._require_leader_id()
        store = self.stores[leader_id]
        if store.has_authenticated_schedule(producer_id, sequence, schedule_digest):
            return
        store.validate_authenticated_schedule(producer_id, sequence, schedule_digest)
        command = json.dumps({
            "schema": "openlink.producer-sequence.v1",
            "producer_id": producer_id,
            "sequence": sequence,
            "schedule_digest": schedule_digest,
        }, sort_keys=True, separators=(",", ":")).encode("utf-8")
        self.runtimes[leader_id].propose(command)
        self._apply_committed()

    def is_delivered(self, message_id: str) -> bool:
        return self.stores[self._selected_node()].is_delivered(message_id)

    def claim_outbox(self, *args, **kwargs):
        return self.stores[self._require_leader_id()].claim_outbox(*args, **kwargs)

    def acknowledge_outbox(self, *args, **kwargs):
        return self.stores[self._require_leader_id()].acknowledge_outbox(*args, **kwargs)

    def release_outbox(self, *args, **kwargs):
        return self.stores[self._require_leader_id()].release_outbox(*args, **kwargs)

    def outbox_status(self, message_id: str):
        return self.stores[self._require_leader_id()].outbox_status(message_id)

    def _apply_committed(self) -> int:
        applied = 0
        for node_id, runtime in self.runtimes.items():
            with self._apply_locks[node_id]:
                with runtime._lock:
                    committed = tuple(runtime.node.log[:runtime.node.commit_index])
                applied += self._apply_entries(node_id, committed)
        return applied

    def synchronize(self) -> int:
        """Apply any newly committed entries visible on each local Raft node."""
        if not self._started or self._closed:
            raise RuntimeError("networked checkpoint store must be started and open")
        return self._apply_committed()

    def wait_for_commit(
        self, index: int, *, timeout: float = 10.0, require_all: bool = False,
    ) -> int:
        if not self._started or self._closed:
            raise RuntimeError("networked checkpoint store must be started and open")
        if isinstance(index, bool) or not isinstance(index, int) or index < 1:
            raise ValueError("index must be a positive integer")
        if not isinstance(require_all, bool):
            raise TypeError("require_all must be boolean")
        if (
            isinstance(timeout, bool) or not isinstance(timeout, (int, float))
            or not math.isfinite(timeout) or timeout <= 0
        ):
            raise ValueError("timeout must be a finite positive number of seconds")
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            self._apply_committed()
            committed = 0
            for runtime in self.runtimes.values():
                with runtime._lock:
                    if runtime.node.commit_index >= index:
                        committed += 1
            required = len(self.runtimes) if require_all else self.majority
            if committed >= required:
                # A follower may advance its commit index between the first
                # application pass and this count; apply once more before
                # reporting that the requested replica set is synchronized.
                self._apply_committed()
                return committed
            time.sleep(0.025)
        raise TimeoutError(f"Raft commit index {index} did not reach the required replica count")

    def save(
        self,
        checkpoint: RecoveryCheckpoint,
        *,
        expected_version: int | None,
        event_cursor: int = 0,
        delivered: bool = False,
        event_schedule_hash: str | None = None,
        outbox_destination: str | None = None,
        protected_outbox_payload: bytes | None = None,
        outbox_idempotency_key: str | None = None,
    ) -> int:
        with self._proposal_lock:
            return self._save_locked(
                checkpoint,
                expected_version=expected_version,
                event_cursor=event_cursor,
                delivered=delivered,
                event_schedule_hash=event_schedule_hash,
                outbox_destination=outbox_destination,
                protected_outbox_payload=protected_outbox_payload,
                outbox_idempotency_key=outbox_idempotency_key,
            )

    def _save_locked(
        self,
        checkpoint: RecoveryCheckpoint,
        *,
        expected_version: int | None,
        event_cursor: int = 0,
        delivered: bool = False,
        event_schedule_hash: str | None = None,
        outbox_destination: str | None = None,
        protected_outbox_payload: bytes | None = None,
        outbox_idempotency_key: str | None = None,
    ) -> int:
        if not self._started or self._closed:
            raise RuntimeError("networked checkpoint store must be started and open")
        leader_id = self.leader_id
        if leader_id is None:
            raise RuntimeError("a single observable Raft leader is required")
        if not isinstance(checkpoint, RecoveryCheckpoint):
            raise TypeError("checkpoint must be a RecoveryCheckpoint")
        if expected_version is not None and (
            isinstance(expected_version, bool) or not isinstance(expected_version, int)
            or expected_version < 1
        ):
            raise ValueError("expected_version must be a positive integer or None")
        if isinstance(event_cursor, bool) or not isinstance(event_cursor, int) or event_cursor < 0:
            raise ValueError("event_cursor must be a non-negative integer")
        if not isinstance(delivered, bool):
            raise TypeError("delivered must be boolean")
        if event_schedule_hash is not None and (
            not isinstance(event_schedule_hash, str) or len(event_schedule_hash) != 64
            or any(char not in "0123456789abcdef" for char in event_schedule_hash)
        ):
            raise ValueError("event_schedule_hash must be a lowercase SHA-256 hex digest")
        if delivered and checkpoint.current_node not in checkpoint.completed_nodes:
            raise ValueError("delivered checkpoint must include its current node")
        outbox_values = (outbox_destination, protected_outbox_payload, outbox_idempotency_key)
        if any(value is not None for value in outbox_values):
            if not delivered:
                raise ValueError("outbox handoff can only be committed with a delivered checkpoint")
            if not isinstance(outbox_destination, str) or not outbox_destination.strip():
                raise ValueError("outbox_destination must not be empty")
            if not isinstance(protected_outbox_payload, bytes) or not protected_outbox_payload:
                raise ValueError("protected_outbox_payload must be non-empty bytes")
            if not isinstance(outbox_idempotency_key, str) or not outbox_idempotency_key.strip():
                raise ValueError("outbox_idempotency_key must not be empty")
        leader_store = self.stores[leader_id]
        current = leader_store.load(checkpoint.message_id)
        current_version = current.version if current else None
        if current_version != expected_version:
            raise ReplicatedStateDivergenceError(
                f"leader checkpoint version is {current_version}, expected {expected_version}"
            )
        command = self._command(
            checkpoint, expected_version, event_cursor, delivered, event_schedule_hash,
            outbox_destination, protected_outbox_payload, outbox_idempotency_key,
        )
        self.runtimes[leader_id].propose(command)
        self._apply_committed()
        return 1 if expected_version is None else expected_version + 1


class NetworkedCheckpointReplica(ReplicatedCheckpointStore):
    """Process-local checkpoint state machine for exactly one networked Raft node.

    Deploy one instance in each node process. Each replica owns only its local
    checkpoint database and applies only the committed prefix observed on its
    own RaftNodeRuntime. The runtime transports log entries; this class applies
    checkpoint and producer-sequence commands locally after commit.
    """

    def __init__(
        self,
        runtime: RaftNodeRuntime,
        *,
        checkpoint_database_path: str | Path,
    ) -> None:
        if not isinstance(runtime, RaftNodeRuntime):
            raise TypeError("runtime must be a RaftNodeRuntime")
        if runtime._started_once:
            raise ValueError("runtime must not be started before replica construction")
        self.runtime = runtime
        self.node_id = runtime.node.node_id
        self.stores = {
            self.node_id: SQLiteCheckpointStore(checkpoint_database_path),
        }
        self._apply_lock = threading.RLock()
        self._proposal_lock = threading.RLock()
        self._stop_event = threading.Event()
        self._worker: threading.Thread | None = None
        self._started = False
        self._closed = False
        self._worker_error: Exception | None = None

    @property
    def leader_id(self) -> str | None:
        with self.runtime._lock:
            return self.node_id if self.runtime.node.role == "leader" else None

    def start(self) -> tuple[str, int]:
        if self._closed:
            raise RuntimeError("networked checkpoint replica is closed")
        if self._started:
            raise RuntimeError("networked checkpoint replica is already started")
        address = self.runtime.start()
        self._started = True
        self._worker = threading.Thread(
            target=self._apply_loop,
            name=f"openlink-checkpoint-apply-{self.node_id}",
            daemon=True,
        )
        self._worker.start()
        return address

    def wait_for_leader(self, timeout: float = 10.0) -> str:
        if not self._started or self._closed:
            raise RuntimeError("networked checkpoint replica must be started and open")
        if (
            isinstance(timeout, bool) or not isinstance(timeout, (int, float))
            or not math.isfinite(timeout) or timeout <= 0
        ):
            raise ValueError("timeout must be a finite positive number of seconds")
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            self._raise_worker_error()
            leader = self.leader_id
            if leader is not None:
                return leader
            time.sleep(0.025)
        raise TimeoutError("this replica did not become the elected Raft leader")

    def _raise_worker_error(self) -> None:
        if self._worker_error is not None:
            raise RuntimeError("checkpoint state-machine application failed") from self._worker_error

    def _apply_committed(self) -> int:
        with self._apply_lock:
            with self.runtime._lock:
                committed = tuple(
                    self.runtime.node.log[:self.runtime.node.commit_index]
                )
            return self._apply_entries(self.node_id, committed)

    def _apply_loop(self) -> None:
        while not self._stop_event.wait(0.025):
            try:
                self._apply_committed()
            except Exception as exc:
                self._worker_error = exc
                self._stop_event.set()
                return

    def synchronize(self) -> int:
        if not self._started or self._closed:
            raise RuntimeError("networked checkpoint replica must be started and open")
        self._raise_worker_error()
        return self._apply_committed()

    def wait_for_commit(self, index: int, timeout: float = 10.0) -> int:
        if not self._started or self._closed:
            raise RuntimeError("networked checkpoint replica must be started and open")
        if isinstance(index, bool) or not isinstance(index, int) or index < 1:
            raise ValueError("index must be a positive integer")
        if (
            isinstance(timeout, bool) or not isinstance(timeout, (int, float))
            or not math.isfinite(timeout) or timeout <= 0
        ):
            raise ValueError("timeout must be a finite positive number of seconds")
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            self._raise_worker_error()
            self._apply_committed()
            with self.runtime._lock:
                committed = self.runtime.node.commit_index
            if committed >= index:
                return committed
            time.sleep(0.025)
        raise TimeoutError(f"local Raft commit index {index} was not reached")

    def load(self, message_id: str):
        return self.stores[self.node_id].load(message_id)

    def has_authenticated_schedule(
        self, producer_id: str, sequence: int, schedule_digest: str
    ) -> bool:
        return self.stores[self.node_id].has_authenticated_schedule(
            producer_id, sequence, schedule_digest,
        )

    def accept_authenticated_schedule(
        self, producer_id: str, sequence: int, schedule_digest: str
    ) -> None:
        with self._proposal_lock:
            if not self._started or self._closed:
                raise RuntimeError("networked checkpoint replica must be started and open")
            self._raise_worker_error()
            if self.leader_id is None:
                raise NotLeaderError("only the elected local leader can accept a signed schedule")
            store = self.stores[self.node_id]
            if store.has_authenticated_schedule(producer_id, sequence, schedule_digest):
                return
            store.validate_authenticated_schedule(producer_id, sequence, schedule_digest)
            command = json.dumps({
                "schema": "openlink.producer-sequence.v1",
                "producer_id": producer_id,
                "sequence": sequence,
                "schedule_digest": schedule_digest,
            }, sort_keys=True, separators=(",", ":")).encode("utf-8")
            self.runtime.propose(command)
            self._apply_committed()

    def is_delivered(self, message_id: str) -> bool:
        return self.stores[self.node_id].is_delivered(message_id)

    def _require_local_leader(self) -> SQLiteCheckpointStore:
        if self.leader_id is None:
            raise NotLeaderError("outbox operations require the elected local leader")
        return self.stores[self.node_id]

    def claim_outbox(self, *args, **kwargs):
        return self._require_local_leader().claim_outbox(*args, **kwargs)

    def acknowledge_outbox(self, *args, **kwargs):
        return self._require_local_leader().acknowledge_outbox(*args, **kwargs)

    def release_outbox(self, *args, **kwargs):
        return self._require_local_leader().release_outbox(*args, **kwargs)

    def outbox_status(self, message_id: str):
        return self._require_local_leader().outbox_status(message_id)

    def save(
        self,
        checkpoint: RecoveryCheckpoint,
        *,
        expected_version: int | None,
        event_cursor: int = 0,
        delivered: bool = False,
        event_schedule_hash: str | None = None,
        outbox_destination: str | None = None,
        protected_outbox_payload: bytes | None = None,
        outbox_idempotency_key: str | None = None,
    ) -> int:
        with self._proposal_lock:
            if not self._started or self._closed:
                raise RuntimeError("networked checkpoint replica must be started and open")
            self._raise_worker_error()
            if self.leader_id is None:
                raise NotLeaderError("only the elected local leader can save checkpoints")
            if not isinstance(checkpoint, RecoveryCheckpoint):
                raise TypeError("checkpoint must be a RecoveryCheckpoint")
            if expected_version is not None and (
                isinstance(expected_version, bool) or not isinstance(expected_version, int)
                or expected_version < 1
            ):
                raise ValueError("expected_version must be a positive integer or None")
            if isinstance(event_cursor, bool) or not isinstance(event_cursor, int) or event_cursor < 0:
                raise ValueError("event_cursor must be a non-negative integer")
            if not isinstance(delivered, bool):
                raise TypeError("delivered must be boolean")
            if event_schedule_hash is not None and (
                not isinstance(event_schedule_hash, str) or len(event_schedule_hash) != 64
                or any(char not in "0123456789abcdef" for char in event_schedule_hash)
            ):
                raise ValueError("event_schedule_hash must be a lowercase SHA-256 hex digest")
            if delivered and checkpoint.current_node not in checkpoint.completed_nodes:
                raise ValueError("delivered checkpoint must include its current node")
            outbox_values = (outbox_destination, protected_outbox_payload, outbox_idempotency_key)
            if any(value is not None for value in outbox_values):
                if not delivered:
                    raise ValueError("outbox handoff can only be committed with a delivered checkpoint")
                if not isinstance(outbox_destination, str) or not outbox_destination.strip():
                    raise ValueError("outbox_destination must not be empty")
                if not isinstance(protected_outbox_payload, bytes) or not protected_outbox_payload:
                    raise ValueError("protected_outbox_payload must be non-empty bytes")
                if not isinstance(outbox_idempotency_key, str) or not outbox_idempotency_key.strip():
                    raise ValueError("outbox_idempotency_key must not be empty")
            store = self.stores[self.node_id]
            current = store.load(checkpoint.message_id)
            current_version = current.version if current else None
            if current_version != expected_version:
                raise ReplicatedStateDivergenceError(
                    f"local checkpoint version is {current_version}, expected {expected_version}"
                )
            command = self._command(
                checkpoint, expected_version, event_cursor, delivered, event_schedule_hash,
                outbox_destination, protected_outbox_payload, outbox_idempotency_key,
            )
            self.runtime.propose(command)
            self._apply_committed()
            return 1 if expected_version is None else expected_version + 1

    def close(self) -> None:
        if self._closed:
            return
        self._stop_event.set()
        if self._worker is not None:
            self._worker.join(timeout=5.0)
        self.runtime.stop()
        self.stores[self.node_id].close()
        if self.runtime.node.storage is not None:
            self.runtime.node.storage.close()
        self._closed = True

    def __enter__(self):
        self.start()
        return self

    def __exit__(self, exc_type, exc, traceback):
        self.close()
