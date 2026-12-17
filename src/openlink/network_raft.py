"""Authenticated Raft RPC adapters over the OpenLink TLS peer transport.

The adapter exposes RequestVote and AppendEntries for a single RaftNode. It
does not implement election timers, cluster orchestration, membership changes,
or snapshots; those remain higher-level distributed-consensus work.
"""
from __future__ import annotations

import base64
import binascii
from dataclasses import dataclass
from typing import Any, Mapping

from .raft import RaftEntry, RaftNode
from .transport import PeerAuthenticationError, PeerProtocolError, TLSJSONPeerTransport


def _integer(value: Any, name: str, *, minimum: int = 0) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
        raise PeerProtocolError(f"{name} must be an integer >= {minimum}")
    return value


def _keys(payload: Mapping[str, Any], expected: set[str]) -> None:
    if set(payload) != expected:
        raise PeerProtocolError("Raft RPC payload has missing or unexpected fields")


@dataclass(frozen=True, slots=True)
class RaftVoteResponse:
    term: int
    vote_granted: bool


@dataclass(frozen=True, slots=True)
class RaftAppendResponse:
    term: int
    success: bool
    conflict_index: int | None = None


class RaftPeerRPCHandler:
    """Dispatch authenticated peer RPCs to one local RaftNode."""

    def __init__(self, node: RaftNode, member_ids: set[str] | frozenset[str]) -> None:
        if not isinstance(node, RaftNode):
            raise TypeError("node must be a RaftNode")
        members = frozenset(member_ids)
        if node.node_id not in members or any(
            not isinstance(member, str) or not member.strip() for member in members
        ):
            raise ValueError("member_ids must include this node and contain valid IDs")
        self.node = node
        self.member_ids = members

    def __call__(self, sender_id: str, payload: dict[str, Any]) -> dict[str, Any]:
        if sender_id not in self.member_ids or sender_id == self.node.node_id:
            raise PeerAuthenticationError("RPC sender is not an authorized remote cluster member")
        if not isinstance(payload, dict):
            raise PeerProtocolError("Raft RPC payload must be an object")
        rpc = payload.get("rpc")
        if rpc == "request_vote":
            _keys(payload, {"rpc", "term", "candidate_id", "last_log_index", "last_log_term"})
            if payload["candidate_id"] != sender_id:
                raise PeerAuthenticationError("candidate ID does not match authenticated sender")
            granted = self.node.request_vote(
                _integer(payload["term"], "term", minimum=1),
                sender_id,
                _integer(payload["last_log_index"], "last_log_index"),
                _integer(payload["last_log_term"], "last_log_term"),
            )
            return {"term": self.node.current_term, "vote_granted": granted}
        if rpc == "append_entries":
            _keys(payload, {
                "rpc", "term", "leader_id", "previous_index", "previous_term",
                "entries", "leader_commit", "replace_log",
            })
            if payload["leader_id"] != sender_id:
                raise PeerAuthenticationError("leader ID does not match authenticated sender")
            if not isinstance(payload["replace_log"], bool):
                raise PeerProtocolError("replace_log must be a boolean")
            raw_entries = payload["entries"]
            if not isinstance(raw_entries, list) or len(raw_entries) > 10_000:
                raise PeerProtocolError("entries must be a list containing at most 10000 items")
            entries = []
            for raw in raw_entries:
                if not isinstance(raw, dict) or set(raw) != {"index", "term", "command_b64"}:
                    raise PeerProtocolError("each log entry must contain index, term and command_b64")
                encoded = raw["command_b64"]
                if not isinstance(encoded, str):
                    raise PeerProtocolError("command_b64 must be a string")
                try:
                    command = base64.b64decode(encoded, validate=True)
                except (ValueError, binascii.Error) as exc:
                    raise PeerProtocolError("command_b64 is not valid base64") from exc
                entries.append(RaftEntry(
                    _integer(raw["index"], "entry.index", minimum=1),
                    _integer(raw["term"], "entry.term", minimum=1),
                    command,
                ))
            request_term = _integer(payload["term"], "term", minimum=1)
            previous_index = _integer(payload["previous_index"], "previous_index")
            previous_term = _integer(payload["previous_term"], "previous_term")
            if request_term < self.node.current_term:
                return {
                    "term": self.node.current_term, "success": False,
                    "conflict_index": len(self.node.log) + 1,
                }
            if request_term > self.node.current_term:
                self.node.current_term = request_term
                self.node.voted_for = None
            # A same-term AppendEntries from an authenticated leader also
            # forces a candidate/old leader to become a follower, even when
            # the log consistency check below rejects this particular batch.
            self.node.role = "follower"
            self.node.leader_id = sender_id
            self.node._persist()
            if previous_index > len(self.node.log):
                return {
                    "term": self.node.current_term, "success": False,
                    "conflict_index": len(self.node.log) + 1,
                }
            if previous_index:
                local_term = self.node.log[previous_index - 1].term
                if local_term != previous_term:
                    conflict_index = previous_index
                    while (
                        conflict_index > 1
                        and self.node.log[conflict_index - 2].term == local_term
                    ):
                        conflict_index -= 1
                    return {
                        "term": self.node.current_term, "success": False,
                        "conflict_index": conflict_index,
                    }
            if payload["replace_log"] and len(entries) < self.node.commit_index:
                return {
                    "term": self.node.current_term, "success": False,
                    "conflict_index": self.node.commit_index + 1,
                }
            accepted = self.node.append_entries(
                request_term,
                sender_id,
                previous_index,
                previous_term,
                tuple(entries),
                _integer(payload["leader_commit"], "leader_commit"),
            )
            if accepted and payload["replace_log"] and len(self.node.log) > len(entries):
                del self.node.log[len(entries):]
                self.node._persist()
            return {
                "term": self.node.current_term, "success": accepted,
                "conflict_index": None if accepted else max(1, previous_index),
            }
        raise PeerProtocolError("unsupported Raft RPC method")


class RaftPeerRPCClient:
    """Client-side RequestVote and AppendEntries calls over authenticated TLS."""

    def __init__(self, transport: TLSJSONPeerTransport) -> None:
        if not isinstance(transport, TLSJSONPeerTransport):
            raise TypeError("transport must be a TLSJSONPeerTransport")
        self.transport = transport

    def request_vote(
        self, peer_id: str, host: str, port: int, *, term: int,
        last_log_index: int, last_log_term: int,
    ) -> RaftVoteResponse:
        response = self.transport.request(peer_id, host, port, {
            "rpc": "request_vote", "term": _integer(term, "term", minimum=1),
            "candidate_id": self.transport.local_peer_id,
            "last_log_index": _integer(last_log_index, "last_log_index"),
            "last_log_term": _integer(last_log_term, "last_log_term"),
        })
        if (
            set(response) != {"term", "vote_granted"}
            or not isinstance(response["vote_granted"], bool)
        ):
            raise PeerProtocolError("RequestVote response is malformed")
        return RaftVoteResponse(_integer(response["term"], "response.term"), response["vote_granted"])

    def append_entries(
        self, peer_id: str, host: str, port: int, *, term: int,
        previous_index: int, previous_term: int, entries: tuple[RaftEntry, ...],
        leader_commit: int,
        replace_log: bool = False,
    ) -> RaftAppendResponse:
        if not isinstance(entries, tuple) or any(not isinstance(item, RaftEntry) for item in entries):
            raise TypeError("entries must be a tuple of RaftEntry values")
        if not isinstance(replace_log, bool):
            raise TypeError("replace_log must be a boolean")
        payload = {
            "rpc": "append_entries",
            "term": _integer(term, "term", minimum=1),
            "leader_id": self.transport.local_peer_id,
            "previous_index": _integer(previous_index, "previous_index"),
            "previous_term": _integer(previous_term, "previous_term"),
            "entries": [
                {
                    "index": entry.index, "term": entry.term,
                    "command_b64": base64.b64encode(entry.command).decode("ascii"),
                }
                for entry in entries
            ],
            "leader_commit": _integer(leader_commit, "leader_commit"),
            "replace_log": replace_log,
        }
        response = self.transport.request(peer_id, host, port, payload)
        if (
            set(response) != {"term", "success", "conflict_index"}
            or not isinstance(response["success"], bool)
            or (
                response["conflict_index"] is not None
                and (
                    isinstance(response["conflict_index"], bool)
                    or not isinstance(response["conflict_index"], int)
                    or response["conflict_index"] < 1
                )
            )
        ):
            raise PeerProtocolError("AppendEntries response is malformed")
        return RaftAppendResponse(
            _integer(response["term"], "response.term"),
            response["success"],
            response["conflict_index"],
        )
