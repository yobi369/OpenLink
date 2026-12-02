"""Message-delivery simulation; no real network traffic is transmitted."""

from .models import DeliveryRecord, Message
from .topology import NetworkTopology, NoRouteError


def deliver_message(topology: NetworkTopology, message: Message) -> DeliveryRecord:
    """Return a simulated delivery outcome using the topology's current state."""
    try:
        route = topology.shortest_latency_route(message.source, message.destination)
    except NoRouteError as exc:
        return DeliveryRecord(
            message_id=message.message_id,
            delivered=False,
            route=None,
            reason=str(exc),
        )
    return DeliveryRecord(
        message_id=message.message_id,
        delivered=True,
        route=route,
    )
