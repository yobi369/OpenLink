import pytest

from openlink.federation import FederationDomain, FederationRegistry, PeeringAgreement
from openlink.models import Link, Node
from openlink.recovery import FederationFailureEvent, run_federation_recovery
from openlink.relay import FederatedMessage
from openlink.topology import NetworkTopology


def make_topology():
    topology = NetworkTopology()
    for node, domain in (
        ("a", "alpha"), ("b", "beta"), ("c", "gamma"), ("d", "delta")
    ):
        topology.add_node(Node(node, domain))
    for left, right, latency in (
        ("a", "b", 1), ("b", "c", 1), ("a", "d", 4), ("d", "c", 1),
        ("b", "d", 2),
    ):
        topology.add_link(Link(left, right, latency, 10))
    return topology


def make_registry(beta_enabled=True):
    return FederationRegistry(
        domains=(
            FederationDomain("alpha", "op-a"),
            FederationDomain("beta", "op-b", enabled=beta_enabled),
            FederationDomain("gamma", "op-c"),
            FederationDomain("delta", "op-d"),
        ),
        agreements=(
            PeeringAgreement("alpha", "beta", True, True),
            PeeringAgreement("beta", "gamma", True, True),
            PeeringAgreement("alpha", "delta", True, True),
            PeeringAgreement("delta", "gamma", True, True),
            PeeringAgreement("beta", "delta", True, True),
        ),
    )


def make_message(**changes):
    values = dict(
        message_id="recovery-001", source="a", destination="c",
        payload=b"federated payload", created_step=0, expires_at_step=12,
    )
    values.update(changes)
    return FederatedMessage(**values)


def test_withdrawn_peering_uses_alternative_approved_domain():
    result = run_federation_recovery(
        make_topology(), make_registry(), make_message(),
        (FederationFailureEvent(0, "peering_withdraw", "alpha", "beta"),),
    )
    assert result.status == "delivered"
    assert result.checkpoint.completed_nodes == ("a", "d", "c")
    assert result.route_changes == 0
    assert result.seen_message_ids == frozenset({"recovery-001"})


def test_mid_relay_withdrawal_preserves_completed_hop_and_reroutes():
    first = run_federation_recovery(
        make_topology(), make_registry(), make_message(), max_step=1,
    )
    assert first.status == "paused"
    assert first.checkpoint.current_node == "b"
    assert first.checkpoint.completed_nodes == ("a", "b")

    resumed = run_federation_recovery(
        make_topology(), make_registry(), make_message(),
        (FederationFailureEvent(1, "peering_withdraw", "beta", "gamma"),),
        checkpoint=first.checkpoint,
    )
    assert resumed.status == "delivered"
    assert resumed.checkpoint.completed_nodes == ("a", "b", "d", "c")
    assert [hop.from_node for hop in resumed.checkpoint.hop_trace] == ["a", "b", "d"]
    assert resumed.route_changes == 1
    assert resumed.recovery_time_steps == 1


def test_intermediate_domain_outage_and_recovery_keeps_checkpoint():
    result = run_federation_recovery(
        make_topology(), make_registry(), make_message(),
        (
            FederationFailureEvent(1, "domain_down", "beta"),
            FederationFailureEvent(3, "domain_up", "beta"),
        ),
    )
    assert result.status == "delivered"
    assert result.checkpoint.completed_nodes == ("a", "b", "c")
    assert result.retry_count == 2
    assert result.recovery_time_steps == 3 - 1


def test_domain_outage_before_entry_uses_alternative_route():
    result = run_federation_recovery(
        make_topology(), make_registry(), make_message(),
        (FederationFailureEvent(0, "domain_down", "beta"),),
    )
    assert result.status == "delivered"
    assert result.checkpoint.completed_nodes == ("a", "d", "c")


def test_unapproved_alternative_is_never_used():
    registry = make_registry()
    registry = FederationRegistry(
        registry.domains,
        tuple(
            PeeringAgreement(item.domain_a, item.domain_b, item.approved_by_a,
                             item.approved_by_b, enabled=False)
            if item.domain_pair in {("delta", "gamma"), ("beta", "delta"), ("beta", "gamma")}
            else item
            for item in registry.agreements
        ),
    )
    result = run_federation_recovery(
        make_topology(), registry, make_message(),
        (FederationFailureEvent(0, "peering_withdraw", "alpha", "beta"),),
    )
    assert result.status == "expired"
    assert "d" not in result.checkpoint.completed_nodes


def test_link_failure_and_recovery_are_applied_deterministically():
    result = run_federation_recovery(
        make_topology(), make_registry(), make_message(),
        (
            FederationFailureEvent(0, "link_down", "a", "b"),
            FederationFailureEvent(2, "link_up", "a", "b"),
        ),
    )
    assert result.status == "delivered"
    assert result.checkpoint.completed_nodes == ("a", "d", "c")


def test_duplicate_delivery_is_suppressed():
    result = run_federation_recovery(
        make_topology(), make_registry(), make_message(),
        seen_message_ids=frozenset({"recovery-001"}),
    )
    assert result.status == "duplicate"
    assert result.duplicate_suppressions == 1
    assert result.delivery_rate == 0.0
    assert result.checkpoint.hop_trace == ()


def test_expiry_reports_zero_delivery_rate():
    result = run_federation_recovery(
        make_topology(), make_registry(), make_message(expires_at_step=2),
        (FederationFailureEvent(0, "peering_withdraw", "alpha", "beta"),
         FederationFailureEvent(0, "peering_withdraw", "alpha", "delta")),
    )
    assert result.status == "expired"
    assert result.delivery_rate == 0.0
    assert result.delivered_step is None


def test_checkpoint_rejects_mismatched_message():
    first = run_federation_recovery(
        make_topology(), make_registry(), make_message(), max_step=1,
    )
    with pytest.raises(ValueError, match="message_id"):
        run_federation_recovery(
            make_topology(), make_registry(), make_message(message_id="other"),
            checkpoint=first.checkpoint,
        )


def test_events_must_be_sorted_and_resume_events_must_be_future_only():
    with pytest.raises(ValueError, match="ordered"):
        run_federation_recovery(
            make_topology(), make_registry(), make_message(),
            (FederationFailureEvent(2, "domain_down", "beta"),
             FederationFailureEvent(1, "domain_up", "beta")),
        )
    first = run_federation_recovery(
        make_topology(), make_registry(), make_message(), max_step=2,
    )
    with pytest.raises(ValueError, match="precede"):
        run_federation_recovery(
            make_topology(), make_registry(), make_message(),
            (FederationFailureEvent(1, "domain_down", "beta"),),
            checkpoint=first.checkpoint,
        )


def test_recovery_summary_aggregates_delivery_recovery_and_duplicates():
    recovered = run_federation_recovery(
        make_topology(), make_registry(), make_message(message_id="recovered"),
        (
            FederationFailureEvent(1, "domain_down", "beta"),
            FederationFailureEvent(3, "domain_up", "beta"),
        ),
    )
    expired = run_federation_recovery(
        make_topology(), make_registry(), make_message(message_id="expired", expires_at_step=2),
        (
            FederationFailureEvent(0, "peering_withdraw", "alpha", "beta"),
            FederationFailureEvent(0, "peering_withdraw", "alpha", "delta"),
        ),
    )
    duplicate = run_federation_recovery(
        make_topology(), make_registry(), make_message(message_id="duplicate"),
        seen_message_ids=frozenset({"duplicate"}),
    )
    from openlink.recovery import summarize_federation_recovery

    summary = summarize_federation_recovery((recovered, expired, duplicate))
    assert summary.attempted_messages == 3
    assert summary.delivered_messages == 1
    assert summary.delivery_rate == pytest.approx(1 / 3)
    assert summary.mean_recovery_time_steps == 2
    assert summary.total_retries == recovered.retry_count + expired.retry_count
    assert summary.duplicate_suppressions == 1


def test_recovery_summary_rejects_empty_or_invalid_results():
    from openlink.recovery import summarize_federation_recovery

    with pytest.raises(ValueError, match="non-empty"):
        summarize_federation_recovery(())
    with pytest.raises(TypeError, match="FederationRecoveryResult"):
        summarize_federation_recovery((object(),))
