"""Deterministic Raft consensus model for reproducible federation experiments.

This is a protocol model with an in-memory transport. It is not a networked,
production Raft service and does not claim durable node state.
"""
from __future__ import annotations

from dataclasses import dataclass, field


class NoQuorumError(RuntimeError):
    """A proposal or election could not obtain a majority."""


class NotLeaderError(RuntimeError):
    """The node is not the current leader for the observed term."""


@dataclass(frozen=True, slots=True)
class RaftEntry:
    index: int
    term: int
    command: bytes


@dataclass(slots=True)
class RaftNode:
    node_id: str
    current_term: int = 0
    voted_for: str | None = None
    log: list[RaftEntry] = field(default_factory=list)
    commit_index: int = 0
    role: str = "follower"
    leader_id: str | None = None

    def request_vote(
        self, term: int, candidate_id: str, last_log_index: int, last_log_term: int
    ) -> bool:
        if term < self.current_term:
            return False
        if term > self.current_term:
            self.current_term = term
            self.voted_for = None
            self.role = "follower"
            self.leader_id = None
        local_last_term = self.log[-1].term if self.log else 0
        local_last_index = len(self.log)
        candidate_is_current = (last_log_term, last_log_index) >= (
            local_last_term, local_last_index
        )
        if candidate_is_current and self.voted_for in (None, candidate_id):
            self.voted_for = candidate_id
            return True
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
            return False
        if previous_index and self.log[previous_index - 1].term != previous_term:
            return False
        for entry in entries:
            if entry.index != previous_index + 1:
                return False
            existing_index = entry.index - 1
            if existing_index < len(self.log):
                existing = self.log[existing_index]
                if existing.term != entry.term:
                    del self.log[existing_index:]
                elif existing.command != entry.command:
                    raise ValueError("Raft log matching invariant violated")
            if existing_index == len(self.log):
                self.log.append(entry)
            previous_index = entry.index
        self.commit_index = min(leader_commit, len(self.log))
        return True


class RaftCluster:
    """Small deterministic cluster for majority, partition and leader-change tests."""

    def __init__(self, node_ids: tuple[str, ...]) -> None:
        if len(node_ids) < 3 or len(set(node_ids)) != len(node_ids):
            raise ValueError("Raft cluster requires at least three unique node IDs")
        if any(not isinstance(item, str) or not item.strip() for item in node_ids):
            raise ValueError("node IDs must be non-empty strings")
        self.nodes = {node_id: RaftNode(node_id) for node_id in node_ids}
        self.majority = len(node_ids) // 2 + 1
        self._partitions: tuple[frozenset[str], ...] | None = None
        self.leader_id: str | None = None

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
                raise NoQuorumError("candidate discovered a higher term")
        if votes < self.majority:
            candidate.role = "follower"
            raise NoQuorumError("leader election did not obtain a majority")
        candidate.role = "leader"
        candidate.leader_id = candidate_id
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
                self.leader_id = None
                raise NotLeaderError("leader stepped down after observing a higher term")
            if accepted:
                acknowledgements += 1
        if acknowledgements < self.majority:
            raise NoQuorumError("log entry was not committed because a majority was unavailable")
        leader.commit_index = entry.index
        for node_id, follower in self.nodes.items():
            if node_id == leader.node_id or not self._reachable(leader.node_id, node_id):
                continue
            follower.append_entries(
                leader.current_term, leader.node_id, 0, 0, tuple(leader.log),
                leader.commit_index,
            )
        return entry

    def committed_entries(self, node_id: str) -> tuple[RaftEntry, ...]:
        node = self.nodes[node_id]
        return tuple(node.log[:node.commit_index])
