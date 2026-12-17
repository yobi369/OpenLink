"""Deterministic Raft protocol model with optional per-node SQLite persistence.

Transport and partitions are simulated in memory. Persistent terms, votes, logs,
and commit indexes are stored independently per node when storage_paths are given.
This is a research harness, not a networked production Raft service.
"""
from __future__ import annotations

import sqlite3
import threading
from dataclasses import dataclass, field


class NoQuorumError(RuntimeError):
    """A proposal or election could not obtain a majority."""


class NotLeaderError(RuntimeError):
    """The node is not the current leader for the observed term."""


class RaftStorageCorruptionError(RuntimeError):
    """Persisted Raft state violates log or commit invariants."""


@dataclass(frozen=True, slots=True)
class RaftEntry:
    index: int
    term: int
    command: bytes

    def __post_init__(self) -> None:
        if isinstance(self.index, bool) or not isinstance(self.index, int) or self.index < 1:
            raise ValueError("Raft entry index must be a positive integer")
        if isinstance(self.term, bool) or not isinstance(self.term, int) or self.term < 1:
            raise ValueError("Raft entry term must be a positive integer")
        if not isinstance(self.command, bytes) or not self.command:
            raise ValueError("Raft entry command must be non-empty bytes")


class SQLiteRaftStorage:
    """Atomic local persistence for one Raft node's term, vote, log and commit index."""

    def __init__(self, database: str) -> None:
        self.connection = sqlite3.connect(
            database, timeout=10, isolation_level=None, check_same_thread=False
        )
        self._lock = threading.RLock()
        self.connection.execute("PRAGMA journal_mode=WAL")
        self.connection.execute("PRAGMA synchronous=FULL")
        self.connection.execute("PRAGMA fullfsync=ON")
        self.connection.execute("PRAGMA checkpoint_fullfsync=ON")
        self.connection.execute("""
            CREATE TABLE IF NOT EXISTS raft_state (
                singleton INTEGER PRIMARY KEY CHECK(singleton=1),
                current_term INTEGER NOT NULL,
                voted_for TEXT,
                commit_index INTEGER NOT NULL
            )
        """)
        self.connection.execute("""
            CREATE TABLE IF NOT EXISTS raft_log (
                entry_index INTEGER PRIMARY KEY,
                term INTEGER NOT NULL,
                command BLOB NOT NULL
            )
        """)

    def load(self):
        with self._lock:
            state = self.connection.execute(
                "SELECT current_term, voted_for, commit_index FROM raft_state WHERE singleton=1"
            ).fetchone()
            entries = self.connection.execute(
                "SELECT entry_index, term, command FROM raft_log ORDER BY entry_index"
            ).fetchall()
            decoded = [RaftEntry(index, term, bytes(command)) for index, term, command in entries]
            if state is None:
                if decoded:
                    raise RaftStorageCorruptionError("Raft log exists without persistent node state")
            else:
                current_term, voted_for, commit_index = state
                if (
                    current_term < 0 or commit_index < 0 or commit_index > len(decoded)
                    or (decoded and current_term < decoded[-1].term)
                    or any(entry.index != index for index, entry in enumerate(decoded, start=1))
                    or any(left.term > right.term for left, right in zip(decoded, decoded[1:]))
                ):
                    raise RaftStorageCorruptionError("persisted Raft term, log or commit index is inconsistent")
            return state, decoded

    def save(self, current_term, voted_for, commit_index, log) -> None:
        with self._lock:
            connection = self.connection
            connection.execute("BEGIN IMMEDIATE")
            try:
                connection.execute("""
                    INSERT INTO raft_state(singleton, current_term, voted_for, commit_index)
                    VALUES(1, ?, ?, ?)
                    ON CONFLICT(singleton) DO UPDATE SET
                        current_term=excluded.current_term,
                        voted_for=excluded.voted_for,
                        commit_index=excluded.commit_index
                """, (current_term, voted_for, commit_index))
                connection.execute("DELETE FROM raft_log")
                connection.executemany(
                    "INSERT INTO raft_log(entry_index, term, command) VALUES(?, ?, ?)",
                    [(entry.index, entry.term, entry.command) for entry in log],
                )
                connection.execute("COMMIT")
            except Exception:
                connection.execute("ROLLBACK")
                raise

    def close(self) -> None:
        with self._lock:
            self.connection.close()


@dataclass(slots=True)
class RaftNode:
    node_id: str
    current_term: int = 0
    voted_for: str | None = None
    log: list[RaftEntry] = field(default_factory=list)
    commit_index: int = 0
    role: str = "follower"
    leader_id: str | None = None
    storage: SQLiteRaftStorage | None = None

    def __post_init__(self) -> None:
        if self.storage is not None:
            state, entries = self.storage.load()
            if state is not None:
                self.current_term, self.voted_for, self.commit_index = state
                self.log = entries
            else:
                self._persist()

    def _persist(self) -> None:
        if self.storage is not None:
            self.storage.save(self.current_term, self.voted_for, self.commit_index, self.log)

    def request_vote(
        self, term: int, candidate_id: str, last_log_index: int, last_log_term: int
    ) -> bool:
        if term < self.current_term:
            return False
        changed = False
        if term > self.current_term:
            self.current_term = term
            self.voted_for = None
            self.role = "follower"
            self.leader_id = None
            changed = True
        local_last_term = self.log[-1].term if self.log else 0
        local_last_index = len(self.log)
        candidate_is_current = (last_log_term, last_log_index) >= (
            local_last_term, local_last_index
        )
        if candidate_is_current and self.voted_for in (None, candidate_id):
            self.voted_for = candidate_id
            self._persist()
            return True
        if changed:
            self._persist()
        return False

    def append_entries(
        self,
        term: int,
        leader_id: str,
        previous_index: int,
        previous_term: int,
        entries: tuple[RaftEntry, ...],
        leader_commit: int,
    ) -> bool:
        if term < self.current_term:
            return False
        if term > self.current_term:
            self.current_term = term
            self.voted_for = None
        self.role = "follower"
        self.leader_id = leader_id
        if previous_index > len(self.log):
            self._persist()
            return False
        if previous_index and self.log[previous_index - 1].term != previous_term:
            self._persist()
            return False
        for entry in entries:
            if entry.index != previous_index + 1 or entry.term > term:
                self._persist()
                return False
            existing_index = entry.index - 1
            if existing_index < len(self.log):
                existing = self.log[existing_index]
                if existing.term != entry.term:
                    if entry.index <= self.commit_index:
                        self._persist()
                        return False
                    del self.log[existing_index:]
                elif existing.command != entry.command:
                    raise ValueError("Raft log matching invariant violated")
            if existing_index == len(self.log):
                self.log.append(entry)
            previous_index = entry.index
        self.commit_index = max(self.commit_index, min(leader_commit, len(self.log)))
        self._persist()
        return True


class RaftCluster:
    """Small deterministic cluster for majority, partition and restart experiments."""

    def __init__(
        self,
        node_ids: tuple[str, ...],
        *,
        storage_paths: dict[str, str] | None = None,
    ) -> None:
        if len(node_ids) < 3 or len(set(node_ids)) != len(node_ids):
            raise ValueError("Raft cluster requires at least three unique node IDs")
        if any(not isinstance(item, str) or not item.strip() for item in node_ids):
            raise ValueError("node IDs must be non-empty strings")
        if storage_paths is not None and set(storage_paths) != set(node_ids):
            raise ValueError("storage_paths must provide exactly one database per node")
        self._stores = {}
        self.nodes = {}
        for node_id in node_ids:
            storage = None
            if storage_paths is not None:
                storage = SQLiteRaftStorage(storage_paths[node_id])
                self._stores[node_id] = storage
            self.nodes[node_id] = RaftNode(node_id, storage=storage)
        self.majority = len(node_ids) // 2 + 1
        self._partitions: tuple[frozenset[str], ...] | None = None
        self.leader_id: str | None = None

    def close(self) -> None:
        for storage in self._stores.values():
            storage.close()
        self._stores.clear()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, traceback):
        self.close()

    def set_partitions(self, groups: tuple[tuple[str, ...], ...]) -> None:
        flattened = [node for group in groups for node in group]
        if set(flattened) != set(self.nodes) or len(flattened) != len(set(flattened)):
            raise ValueError("partitions must cover every node exactly once")
        if any(not group for group in groups):
            raise ValueError("partition groups must not be empty")
        self._partitions = tuple(frozenset(group) for group in groups)

    def heal(self) -> None:
        self._partitions = None

    def _reachable(self, left: str, right: str) -> bool:
        if left == right or self._partitions is None:
            return True
        return any(left in group and right in group for group in self._partitions)

    def elect(self, candidate_id: str) -> str:
        if candidate_id not in self.nodes:
            raise KeyError(candidate_id)
        candidate = self.nodes[candidate_id]
        candidate.current_term += 1
        candidate.role = "candidate"
        candidate.voted_for = candidate_id
        candidate.leader_id = None
        candidate._persist()
        votes = 1
        last_index = len(candidate.log)
        last_term = candidate.log[-1].term if candidate.log else 0
        for node_id, voter in self.nodes.items():
            if node_id == candidate_id or not self._reachable(candidate_id, node_id):
                continue
            if voter.request_vote(candidate.current_term, candidate_id, last_index, last_term):
                votes += 1
            if voter.current_term > candidate.current_term:
                candidate.current_term = voter.current_term
                candidate.role = "follower"
                candidate.voted_for = None
                candidate._persist()
                raise NoQuorumError("candidate discovered a higher term")
        if votes < self.majority:
            candidate.role = "follower"
            candidate._persist()
            raise NoQuorumError("leader election did not obtain a majority")
        candidate.role = "leader"
        candidate.leader_id = candidate_id
        candidate._persist()
        self.leader_id = candidate_id
        return candidate_id

    def propose(self, command: bytes) -> RaftEntry:
        if not isinstance(command, bytes) or not command:
            raise ValueError("command must be non-empty bytes")
        if self.leader_id is None:
            raise NotLeaderError("cluster has no elected leader")
        leader = self.nodes[self.leader_id]
        if leader.role != "leader":
            raise NotLeaderError("elected node is no longer leader")
        entry = RaftEntry(len(leader.log) + 1, leader.current_term, command)
        leader.log.append(entry)
        leader._persist()
        acknowledgements = 1
        for node_id, follower in self.nodes.items():
            if node_id == leader.node_id or not self._reachable(leader.node_id, node_id):
                continue
            accepted = follower.append_entries(
                leader.current_term, leader.node_id, 0, 0, tuple(leader.log),
                leader.commit_index,
            )
            if follower.current_term > leader.current_term:
                leader.current_term = follower.current_term
                leader.role = "follower"
                leader.leader_id = follower.leader_id
                leader._persist()
                self.leader_id = None
                raise NotLeaderError("leader stepped down after observing a higher term")
            if accepted:
                acknowledgements += 1
        if acknowledgements < self.majority:
            raise NoQuorumError("log entry was not committed because a majority was unavailable")
        leader.commit_index = entry.index
        leader._persist()
        self.synchronize()
        return entry

    def synchronize(self) -> int:
        """Replicate the leader's committed prefix to every currently reachable peer."""
        if self.leader_id is None:
            raise NotLeaderError("cluster has no elected leader")
        leader = self.nodes[self.leader_id]
        acknowledgements = 1
        for node_id, follower in self.nodes.items():
            if node_id == leader.node_id or not self._reachable(leader.node_id, node_id):
                continue
            accepted = follower.append_entries(
                leader.current_term, leader.node_id, 0, 0, tuple(leader.log),
                leader.commit_index,
            )
            if follower.current_term > leader.current_term:
                leader.current_term = follower.current_term
                leader.role = "follower"
                leader._persist()
                self.leader_id = None
                raise NotLeaderError("leader stepped down after observing a higher term")
            if accepted:
                acknowledgements += 1
        return acknowledgements

    def committed_entries(self, node_id: str) -> tuple[RaftEntry, ...]:
        node = self.nodes[node_id]
        return tuple(node.log[:node.commit_index])
