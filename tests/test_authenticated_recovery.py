from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
import pytest

from openlink.durable_recovery import run_authenticated_durable_federation_recovery
from openlink.recovery import FederationFailureEvent
from openlink.security import EventAuthenticationError, sign_event_schedule
from openlink.storage import SQLiteCheckpointStore
from test_recovery import make_message, make_registry, make_topology


def keys():
    private = Ed25519PrivateKey.generate()
    return (
        private.private_bytes(
            serialization.Encoding.Raw, serialization.PrivateFormat.Raw,
            serialization.NoEncryption(),
        ),
        private.public_key().public_bytes(
            serialization.Encoding.Raw, serialization.PublicFormat.Raw,
        ),
    )


def test_authenticated_schedule_runs_and_identical_restart_is_idempotent(tmp_path):
    private, public = keys()
    events = (FederationFailureEvent(0, "link_down", "a", "b"),)
    envelope = sign_event_schedule("operator-a", 1, 10, 100, events, private)
    with SQLiteCheckpointStore(tmp_path / "authenticated.sqlite3") as store:
        first = run_authenticated_durable_federation_recovery(
            store, make_topology(), make_registry(), make_message(), envelope,
            {"operator-a": public}, now=20, max_step=1,
        )
        second = run_authenticated_durable_federation_recovery(
            store, make_topology(), make_registry(), make_message(), envelope,
            {"operator-a": public}, now=20, max_step=2,
        )
        assert first.result.status == "paused"
        assert second.resumed
        assert second.checkpoint_version > first.checkpoint_version


def test_authenticated_producer_sequence_cannot_be_replayed_or_rebound(tmp_path):
    private, public = keys()
    events = (FederationFailureEvent(0, "link_down", "a", "b"),)
    first = sign_event_schedule("operator-a", 2, 10, 100, events, private)
    older = sign_event_schedule("operator-a", 1, 10, 100, events, private)
    rebound = sign_event_schedule(
        "operator-a", 2, 10, 100,
        (FederationFailureEvent(0, "link_up", "a", "b"),), private,
    )
    with SQLiteCheckpointStore(tmp_path / "sequence.sqlite3") as store:
        run_authenticated_durable_federation_recovery(
            store, make_topology(), make_registry(), make_message(), first,
            {"operator-a": public}, now=20, max_step=1,
        )
        with pytest.raises(ValueError, match="replay"):
            run_authenticated_durable_federation_recovery(
                store, make_topology(), make_registry(), make_message(), older,
                {"operator-a": public}, now=20, max_step=2,
            )
        with pytest.raises(ValueError, match="reused"):
            run_authenticated_durable_federation_recovery(
                store, make_topology(), make_registry(), make_message(), rebound,
                {"operator-a": public}, now=20, max_step=2,
            )


def test_authenticated_schedule_rejects_unknown_producer(tmp_path):
    private, _ = keys()
    envelope = sign_event_schedule(
        "operator-a", 1, 10, 100, (FederationFailureEvent(0, "link_down", "a", "b"),),
        private,
    )
    with SQLiteCheckpointStore(tmp_path / "unknown.sqlite3") as store:
        with pytest.raises(EventAuthenticationError, match="not trusted"):
            run_authenticated_durable_federation_recovery(
                store, make_topology(), make_registry(), make_message(), envelope,
                {}, now=20,
            )
