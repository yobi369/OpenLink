import pytest
from openlink.federation import FederationDomain, FederationRegistry, PeeringAgreement
from openlink.models import Link, Node
from openlink.relay import FederatedMessage, relay_federated_message
from openlink.topology import NetworkTopology


def make_topology():
    topology = NetworkTopology()
    for node, domain in (("a", "alpha"), ("b", "beta"), ("c", "gamma")):
        topology.add_node(Node(node, domain))
    topology.add_link(Link("a", "b", 2, 10))
    topology.add_link(Link("b", "c", 3, 10))
    return topology


def make_registry(beta_enabled=True, ab=True, bc=True, max_bytes=100):
    return FederationRegistry(
        domains=(FederationDomain("alpha", "operator-a"),
                 FederationDomain("beta", "operator-b", enabled=beta_enabled),
                 FederationDomain("gamma", "operator-c")),
        agreements=(PeeringAgreement("alpha", "beta", ab, ab, max_message_bytes=max_bytes),
                    PeeringAgreement("beta", "gamma", bc, bc, max_message_bytes=max_bytes)),
    )


def make_message(**overrides):
    values = dict(message_id="msg-001", source="a", destination="c",
                  payload=b"hello federation", created_step=0, expires_at_step=10)
    values.update(overrides)
    return FederatedMessage(**values)


def test_multi_domain_delivery_has_boundary_trace_and_receipt():
    result = relay_federated_message(make_topology(), make_registry(), make_message(), 0)
    assert result.delivered and result.status == "delivered"
    assert [hop.crosses_domain_boundary for hop in result.hop_trace] == [True, True]
    assert all(hop.authorized for hop in result.hop_trace)
    assert [hop.from_domain for hop in result.hop_trace] == ["alpha", "beta"]
    assert result.receipt.message_id == "msg-001"
    assert result.receipt.delivered_step == 2
    assert result.receipt.route.nodes == ("a", "b", "c")
    assert result.seen_message_ids == frozenset({"msg-001"})


def test_duplicate_message_id_is_suppressed():
    result = relay_federated_message(make_topology(), make_registry(), make_message(), 1,
                                     frozenset({"msg-001"}))
    assert result.status == "duplicate" and not result.delivered
    assert result.receipt is None and result.hop_trace == ()


def test_expired_message_is_rejected_before_relay():
    result = relay_federated_message(make_topology(), make_registry(),
                                     make_message(expires_at_step=2), 2)
    assert result.status == "expired" and result.hop_trace == ()


def test_message_expiring_at_destination_gets_no_receipt():
    result = relay_federated_message(make_topology(), make_registry(),
                                     make_message(expires_at_step=2), 0)
    assert result.status == "expired" and result.receipt is None
    assert len(result.hop_trace) == 2


def test_unapproved_boundary_denies_relay():
    result = relay_federated_message(make_topology(), make_registry(ab=False), make_message(), 0)
    assert result.status == "denied" and result.route is None and result.receipt is None


def test_disabled_intermediate_domain_denies_relay():
    result = relay_federated_message(make_topology(), make_registry(beta_enabled=False),
                                     make_message(), 0)
    assert result.status == "denied" and result.receipt is None


def test_message_size_limit_denies_relay():
    result = relay_federated_message(make_topology(), make_registry(max_bytes=3),
                                     make_message(payload=b"too large"), 0)
    assert result.status == "denied" and result.receipt is None


def test_topology_is_not_mutated():
    topology = make_topology()
    before = topology.links
    relay_federated_message(topology, make_registry(), make_message(), 0)
    assert topology.links == before


def test_deduplication_state_changes_only_after_success():
    seen = frozenset({"previous"})
    result = relay_federated_message(make_topology(), make_registry(), make_message(), 0, seen)
    assert result.seen_message_ids == frozenset({"previous", "msg-001"})
    assert seen == frozenset({"previous"})


@pytest.mark.parametrize("step", [-1, True, 1.5])
def test_invalid_current_step_rejected(step):
    with pytest.raises(ValueError, match="current_step"):
        relay_federated_message(make_topology(), make_registry(), make_message(), step)


def test_current_step_cannot_precede_creation():
    with pytest.raises(ValueError, match="precede"):
        relay_federated_message(make_topology(), make_registry(),
            make_message(created_step=3, expires_at_step=8), 2)


def test_message_envelope_validates_payload_and_expiry():
    with pytest.raises(TypeError, match="payload"):
        make_message(payload="not bytes")
    with pytest.raises(ValueError, match="later"):
        make_message(created_step=5, expires_at_step=5)
