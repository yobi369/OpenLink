"""Supervised multi-process Raft node runtime over authenticated peer RPC.

This is an experimental single-process-per-node runtime. It supplies TCP/TLS
listeners, randomized election deadlines, RequestVote campaigns, periodic
AppendEntries heartbeats, and quorum-based proposal replication. It is not a
complete production Raft implementation: persistence/fsync semantics, log
compaction, joint membership, read consistency, and exhaustive safety proofs
remain separate validation gates.
"""
from __future__ import annotations

import math
import random
import socket
import threading
import time
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from .network_raft import RaftPeerRPCClient, RaftPeerRPCHandler
from .raft import NoQuorumError, NotLeaderError, RaftEntry, RaftNode
from .transport import TLSJSONPeerTransport


@dataclass(frozen=True, slots=True)
class PeerAddress:
    host: str
    port: int

    def __post_init__(self) -> None:
        if not isinstance(self.host, str) or not self.host.strip():
            raise ValueError("peer host must be a non-empty string")
        if isinstance(self.port, bool) or not isinstance(self.port, int) or not 1 <= self.port <= 65535:
            raise ValueError("peer port must be between 1 and 65535")


class _RuntimeRPCHandler:
    def __init__(self, runtime: "RaftNodeRuntime") -> None:
        self.runtime = runtime

    def __call__(self, sender_id: str, payload: dict[str, Any]) -> Mapping[str, Any]:
        with self.runtime._lock:
            result = self.runtime._rpc_handler(sender_id, payload)
            if payload.get("rpc") == "request_vote" and result.get("vote_granted"):
                self.runtime._last_leader_contact = time.monotonic()
                self.runtime._reset_election_deadline()
            if payload.get("rpc") == "append_entries" and result.get("success"):
                self.runtime._last_leader_contact = time.monotonic()
                self.runtime._reset_election_deadline()
            return result


class RaftNodeRuntime:
    """Run one Raft node with real sockets and authenticated peer RPCs."""

    def __init__(
        self,
        node: RaftNode,
        transport: TLSJSONPeerTransport,
        bind_address: tuple[str, int],
        peers: Mapping[str, PeerAddress | tuple[str, int]],
        *,
        election_timeout: tuple[float, float] = (0.8, 1.5),
        heartbeat_interval: float = 0.2,
        random_seed: int | None = None,
    ) -> None:
        if not isinstance(node, RaftNode) or not isinstance(transport, TLSJSONPeerTransport):
            raise TypeError("node and transport must be RaftNode and TLSJSONPeerTransport")
        if node.node_id != transport.local_peer_id:
            raise ValueError("Raft node ID must match TLS transport local peer ID")
        if not isinstance(bind_address, tuple) or len(bind_address) != 2:
            raise ValueError("bind_address must be a (host, port) tuple")
        if not isinstance(bind_address[0], str) or not bind_address[0].strip():
            raise ValueError("bind host must be a non-empty string")
        if isinstance(bind_address[1], bool) or not isinstance(bind_address[1], int) or not 0 <= bind_address[1] <= 65535:
            raise ValueError("bind port must be between 0 and 65535")
        normalized: dict[str, PeerAddress] = {}
        for peer_id, address in peers.items():
            if peer_id == node.node_id:
                raise ValueError("peer map must not include the local node")
            normalized[peer_id] = address if isinstance(address, PeerAddress) else PeerAddress(*address)
        if set(normalized) != set(transport.allowed_peer_ids):
            raise ValueError("peer map IDs must exactly match the transport peer allowlist")
        low, high = election_timeout
        if (
            isinstance(low, bool) or isinstance(high, bool)
            or not isinstance(low, (int, float)) or not isinstance(high, (int, float))
            or not math.isfinite(low) or not math.isfinite(high)
            or low <= 0 or high <= low
        ):
            raise ValueError("election_timeout must be an increasing pair of positive seconds")
        if (
            isinstance(heartbeat_interval, bool)
            or not isinstance(heartbeat_interval, (int, float))
            or not math.isfinite(heartbeat_interval)
            or heartbeat_interval <= 0 or heartbeat_interval >= low
        ):
            raise ValueError("heartbeat_interval must be positive and shorter than minimum election timeout")

        self.node = node
        self.transport = transport
        self.bind_address = bind_address
        self.peers = normalized
        self.members = frozenset({node.node_id, *normalized})
        self.majority = len(self.members) // 2 + 1
        if len(self.members) < 3:
            raise ValueError("networked Raft runtime requires at least three configured members")
        self.election_timeout = (float(low), float(high))
        self.heartbeat_interval = float(heartbeat_interval)
        self._random = random.Random(random_seed)
        self._lock = threading.RLock()
        self._stop = threading.Event()
        self._listener: socket.socket | None = None
        self._started_once = False
        self._server_thread: threading.Thread | None = None
        self._consensus_thread: threading.Thread | None = None
        self._connection_threads: set[threading.Thread] = set()
        self._last_leader_contact = time.monotonic()
        self._last_heartbeat = 0.0
        self._election_deadline = 0.0
        self._reset_election_deadline()
        self._rpc_handler = RaftPeerRPCHandler(node, self.members)
        self._locked_handler = _RuntimeRPCHandler(self)
        self._client = RaftPeerRPCClient(transport)
        self._next_index: dict[str, int] = {}
        self.address: tuple[str, int] | None = None

    def _reset_election_deadline(self) -> None:
        self._election_deadline = time.monotonic() + self._random.uniform(*self.election_timeout)

    def start(self) -> tuple[str, int]:
        if self._started_once:
            raise RuntimeError("create a new runtime instance to restart a stopped node")
        if self._listener is not None:
            raise RuntimeError("Raft node runtime is already started")
        self._started_once = True
        listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        listener.bind(self.bind_address)
        listener.listen()
        listener.settimeout(0.2)
        self._listener = listener
        host, port = listener.getsockname()[:2]
        self.address = (str(host), int(port))
        self._last_leader_contact = time.monotonic()
        self._reset_election_deadline()
        self._server_thread = threading.Thread(
            target=self._serve, name=f"openlink-raft-server-{self.node.node_id}", daemon=True,
        )
        self._consensus_thread = threading.Thread(
            target=self._consensus_loop, name=f"openlink-raft-consensus-{self.node.node_id}", daemon=True,
        )
        self._server_thread.start()
        self._consensus_thread.start()
        return self.address

    def stop(self, timeout: float = 5.0) -> None:
        self._stop.set()
        with self._lock:
            if self.node.role in {"leader", "candidate"}:
                self.node.role = "follower"
                self.node.leader_id = None
                self.node._persist()
        listener, self._listener = self._listener, None
        if listener is not None:
            try:
                listener.close()
            except OSError:
                pass
        for thread in (self._server_thread, self._consensus_thread):
            if thread is not None:
                thread.join(timeout=timeout)
        for thread in tuple(self._connection_threads):
            thread.join(timeout=timeout)
        self._server_thread = None
        self._consensus_thread = None
        self.address = None

    def _serve(self) -> None:
        while not self._stop.is_set():
            listener = self._listener
            if listener is None:
                break
            try:
                connection, _ = listener.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            worker = threading.Thread(
                target=self._serve_one, args=(connection,),
                name=f"openlink-raft-rpc-{self.node.node_id}", daemon=True,
            )
            self._connection_threads.add(worker)
            worker.start()

    def _serve_one(self, connection: socket.socket) -> None:
        try:
            self.transport.serve_connection(connection, self._locked_handler)
        except (OSError, TimeoutError, RuntimeError, ValueError):
            # Invalid peers and transient network failures must not kill the listener.
            try:
                connection.close()
            except OSError:
                pass
        finally:
            self._connection_threads.discard(threading.current_thread())

    def _call_peer(self, peer_id: str, operation: str, **kwargs: Any):
        address = self.peers[peer_id]
        if operation == "vote":
            return self._client.request_vote(
                peer_id, address.host, address.port, **kwargs,
            )
        return self._client.append_entries(
            peer_id, address.host, address.port, **kwargs,
        )

    def campaign(self) -> bool:
        """Attempt one RequestVote campaign; return True only after majority."""
        with self._lock:
            self.node.current_term += 1
            term = self.node.current_term
            self.node.role = "candidate"
            self.node.voted_for = self.node.node_id
            self.node.leader_id = None
            self.node._persist()
            last_index = len(self.node.log)
            last_term = self.node.log[-1].term if self.node.log else 0
            self._reset_election_deadline()
        votes = 1
        higher_term: int | None = None
        for peer_id in self.peers:
            if self._stop.is_set():
                return False
            try:
                response = self._call_peer(
                    peer_id, "vote", term=term,
                    last_log_index=last_index, last_log_term=last_term,
                )
            except (OSError, TimeoutError, RuntimeError, ValueError):
                continue
            if response.term > term:
                higher_term = max(higher_term or 0, response.term)
            elif response.vote_granted:
                votes += 1
        with self._lock:
            if higher_term is not None and higher_term > self.node.current_term:
                self.node.current_term = higher_term
                self.node.role = "follower"
                self.node.voted_for = None
                self.node.leader_id = None
                self.node._persist()
                self._reset_election_deadline()
                return False
            if self.node.current_term != term or self.node.role != "candidate":
                return False
            if votes >= self.majority:
                self.node.role = "leader"
                self.node.leader_id = self.node.node_id
                self._next_index = {peer_id: len(self.node.log) + 1 for peer_id in self.peers}
                self._last_heartbeat = 0.0
                self._last_leader_contact = time.monotonic()
                self.node._persist()
                return True
            self.node.role = "follower"
            self.node.leader_id = None
            self.node._persist()
            self._reset_election_deadline()
            return False

    def replicate_once(self) -> int:
        """Replicate the current leader log and commit it only after a quorum."""
        with self._lock:
            if self.node.role != "leader":
                raise NotLeaderError("this node is not the elected leader")
            term = self.node.current_term
            log = tuple(self.node.log)
            commit_index = self.node.commit_index
            replicated_index = len(log)
        acknowledgements = 1
        higher_term: int | None = None
        for peer_id in self.peers:
            if self._stop.is_set():
                break
            next_index = self._next_index.get(peer_id, len(log) + 1)
            replicated = False
            # Backtrack using the follower's conflict hint until the preceding
            # entry matches or the available log prefix has been transferred.
            for _ in range(len(log) + 2):
                next_index = max(1, min(next_index, len(log) + 1))
                previous_index = next_index - 1
                previous_term = log[previous_index - 1].term if previous_index else 0
                entries = tuple(log[next_index - 1:])
                try:
                    response = self._call_peer(
                        peer_id, "append",
                        term=term, previous_index=previous_index,
                        previous_term=previous_term, entries=entries,
                        leader_commit=commit_index, replace_log=False,
                    )
                except (OSError, TimeoutError, RuntimeError, ValueError):
                    break
                if response.term > term:
                    higher_term = max(higher_term or 0, response.term)
                    break
                if response.success:
                    acknowledgements += 1
                    self._next_index[peer_id] = len(log) + 1
                    replicated = True
                    break
                hinted_index = response.conflict_index
                next_index = hinted_index if hinted_index is not None else next_index - 1
                if next_index >= previous_index + 1 and previous_index > 0:
                    next_index = previous_index
                self._next_index[peer_id] = max(1, next_index)
            if not replicated and higher_term is not None:
                break
        with self._lock:
            if higher_term is not None and higher_term > self.node.current_term:
                self.node.current_term = higher_term
                self.node.role = "follower"
                self.node.voted_for = None
                self.node.leader_id = None
                self.node._persist()
                self._reset_election_deadline()
                raise NotLeaderError("leader stepped down after receiving a higher term")
            if self.node.current_term != term or self.node.role != "leader":
                raise NotLeaderError("leadership changed during replication")
            # Only advance through the exact prefix captured before network I/O.
            # Another concurrent proposal may have appended entries while peers
            # were acknowledging this batch; those later entries are not covered
            # by this quorum and must not be marked committed here.
            if (
                acknowledgements >= self.majority
                and replicated_index > self.node.commit_index
                and log
                and log[-1].term == term
            ):
                self.node.commit_index = replicated_index
                self.node._persist()
            self._last_heartbeat = time.monotonic()
        # Send the newly advanced commit index to followers in the next heartbeat.
        return acknowledgements

    def propose(self, command: bytes) -> RaftEntry:
        if not isinstance(command, bytes) or not command:
            raise ValueError("command must be non-empty bytes")
        with self._lock:
            if self.node.role != "leader":
                raise NotLeaderError("this node is not the elected leader")
            entry = RaftEntry(len(self.node.log) + 1, self.node.current_term, command)
            self.node.log.append(entry)
            self.node._persist()
        acknowledgements = self.replicate_once()
        if acknowledgements < self.majority:
            raise NoQuorumError("proposal remains uncommitted because a majority is unavailable")
        return entry

    def _consensus_loop(self) -> None:
        while not self._stop.wait(0.025):
            now = time.monotonic()
            with self._lock:
                role = self.node.role
                if role == "leader":
                    heartbeat_due = now - self._last_heartbeat >= self.heartbeat_interval
                    election_due = False
                else:
                    heartbeat_due = False
                    election_due = now >= self._election_deadline
            if role == "leader" and heartbeat_due:
                try:
                    self.replicate_once()
                except (NoQuorumError, NotLeaderError, OSError, TimeoutError, RuntimeError, ValueError):
                    pass
            elif role != "leader" and election_due:
                self.campaign()
