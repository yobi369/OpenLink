"""OpenLink federated network resilience research simulator."""

from .experiments import (
    ExperimentResult,
    ExperimentSummary,
    FailureScenario,
    run_experiment,
    run_experiments,
)
from .models import DeliveryRecord, Link, Message, Node, Route
from .simulator import deliver_message
from .topology import NetworkTopology, NoRouteError

__all__ = [
    "DeliveryRecord",
    "ExperimentResult",
    "ExperimentSummary",
    "FailureScenario",
    "Link",
    "Message",
    "NetworkTopology",
    "Node",
    "NoRouteError",
    "Route",
    "deliver_message",
    "run_experiment",
    "run_experiments",
]

__version__ = "0.2.0"
