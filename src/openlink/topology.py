"""Deterministic topology storage and minimum-latency route calculation."""

from __future__ import annotations

import heapq

from .models import Link, Node, Route


class NoRouteError(ValueError):
    """Raised when no available path connects the requested endpoints."""


class NetworkTopology:
    def __init__(self) -> None:
        self._nodes: dict[str, Node] = {}
        self._links: dict[frozenset[str], Link] = {}

    @property
    def nodes(self) -> tuple[Node, ...]:
        return tuple(self._nodes[key] for key in sorted(self._nodes))

    @property
    def links(self) -> tuple[Link, ...]:
        return tuple(
            self._links[key]
            for key in sorted(self._links, key=lambda edge: tuple(sorted(edge)))
        )

    def add_node(self, node: Node) -> None:
        if node.node_id in self._nodes:
            raise ValueError(f"duplicate node: {node.node_id}")
        self._nodes[node.node_id] = node

    def add_link(self, link: Link) -> None:
        if link.left not in self._nodes or link.right not in self._nodes:
            raise ValueError("both link endpoints must exist in the topology")
        key = frozenset((link.left, link.right))
        if key in self._links:
            raise ValueError(f"link already exists: {link.left} <-> {link.right}")
        self._links[key] = link

    def set_link_available(self, left: str, right: str, available: bool) -> None:
        key = frozenset((left, right))
        existing = self._links.get(key)
        if existing is None:
            raise KeyError(f"unknown link: {left} <-> {right}")
        self._links[key] = Link(
            left=existing.left,
            right=existing.right,
            latency_ms=existing.latency_ms,
            bandwidth_mbps=existing.bandwidth_mbps,
            available=available,
        )

    def shortest_latency_route(self, source: str, destination: str) -> Route:
        if source not in self._nodes:
            raise KeyError(f"unknown source node: {source}")
        if destination not in self._nodes:
            raise KeyError(f"unknown destination node: {destination}")
        if source == destination:
            raise ValueError("source and destination must differ")

        # Heap ordering by (cost, complete path) makes equal-cost choices deterministic.
        frontier: list[tuple[float, tuple[str, ...], str]] = [(0.0, (source,), source)]
        best: dict[str, tuple[float, tuple[str, ...]]] = {source: (0.0, (source,))}

        while frontier:
            cost, path, current = heapq.heappop(frontier)
            if best.get(current) != (cost, path):
                continue
            if current == destination:
                return Route(nodes=path, estimated_latency_ms=cost)

            for neighbour, link in self._available_neighbours(current):
                next_cost = cost + link.latency_ms
                next_path = path + (neighbour,)
                candidate = (next_cost, next_path)
                if neighbour not in best or candidate < best[neighbour]:
                    best[neighbour] = candidate
                    heapq.heappush(frontier, (next_cost, next_path, neighbour))

        raise NoRouteError(f"no available route from {source} to {destination}")

    def _available_neighbours(self, node_id: str) -> list[tuple[str, Link]]:
        neighbours: list[tuple[str, Link]] = []
        for edge, link in self._links.items():
            if not link.available:
                continue
            if node_id == link.left:
                neighbours.append((link.right, link))
            elif node_id == link.right:
                neighbours.append((link.left, link))
        return sorted(neighbours, key=lambda item: item[0])

    def copy(self) -> "NetworkTopology":
        """Return an isolated topology copy with identical node and link state."""
        duplicate = NetworkTopology()
        for node in self.nodes:
            duplicate.add_node(node)
        for link in self.links:
            duplicate.add_link(link)
        return duplicate

    def is_route_available(self, route: tuple[str, ...]) -> bool:
        """Check whether every hop in a previously computed route is available."""
        if len(route) < 2:
            raise ValueError("a route must contain at least two nodes")
        for node_id in route:
            if node_id not in self._nodes:
                raise KeyError(f"unknown node in route: {node_id}")
        for left, right in zip(route, route[1:]):
            link = self._links.get(frozenset((left, right)))
            if link is None or not link.available:
                return False
        return True
