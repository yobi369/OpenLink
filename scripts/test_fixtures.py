"""Deterministic fixture constructors for the SQLite stress benchmark."""
from openlink.federation import FederationDomain, FederationRegistry, PeeringAgreement
from openlink.models import Link, Node
from openlink.topology import NetworkTopology
from openlink.relay import FederatedMessage


def make_topology():
    topology = NetworkTopology()
    for node, domain in (("a", "alpha"), ("b", "beta"), ("c", "gamma")):
        topology.add_node(Node(node, domain))
    topology.add_link(Link("a", "b", 1, 10))
    topology.add_link(Link("b", "c", 1, 10))
    return topology


def make_registry():
    return FederationRegistry(
        (FederationDomain("alpha", "op-a"), FederationDomain("beta", "op-b"),
         FederationDomain("gamma", "op-c")),
        (PeeringAgreement("alpha", "beta", True, True),
         PeeringAgreement("beta", "gamma", True, True)),
    )


def make_message():
    return FederatedMessage(
        "stress-template", "a", "c", b"metadata-only benchmark payload", 0, 20,
    )
