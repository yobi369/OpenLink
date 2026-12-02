""""Core immutable data models for the OpenLink simulator."""

from dataclasses import dataclass
from math import isfinite


@dataclass(frozen=True, slots=True)
class Node:
    node_id: str
    domain_id: str

    def __post_init__(self) -> None:
        if not self.node_id.strip():
            raise ValueError("node_id must not be empty")
        if not self.domain_id.strip():
            raise ValueError("domain_id must not be empty")


@dataclass(frozen=True, slots=True)
class Link:
    left: str
    right: str
    latency_ms: float
    bandwidth_mbps: float
    available: bool = True

    def __post_init__(self) -> None:
        if not self.left.strip() or not self.right.strip():
            raise ValueError("link endpoints must not be empty")
        if self.left == self.right:
            raise ValueError("self-links are not supported")
        if not isfinite(self.latency_ms) or self.latency_ms <= 0:
            raise ValueError("latency_ms must be finite and positive")
        if not isfinite(self.bandwidth_mbps) or self.bandwidth_mbps <= 0:
            raise ValueError("bandwidth_mbps must be finite and positive")


@dataclass(frozen=True, slots=True)
class Route:
    nodes: tuple[str, ...]
    estimated_latency_ms: float

    def __post_init__(self) -> None:
        if len(self.nodes) < 2:
            raise ValueError("a route must contain at least two nodes")
        if not isfinite(self.estimated_latency_ms) or self.estimated_latency_ms <= 0:
            raise ValueError("route latency must be finite and positive")


@dataclass(frozen=True, slots=True)
class Message:
    message_id: str
    source: str
    destination: str
    payload: bytes

    def __post_init__(self) -> None:
        if not self.message_id.strip():
            raise ValueError("message_id must not be empty")
        if not self.source.strip() or not self.destination.strip():
            raise ValueError("message endpoints must not be empty")
        if self.source == self.destination:
            raise ValueError("source and destination must differ")


@dataclass(frozen=True, slots=True)
class DeliveryRecord:
    message_id: str
    delivered: bool
    route: Route | None
    reason: str | None = None
"