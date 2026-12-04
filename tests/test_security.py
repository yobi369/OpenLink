from dataclasses import replace

import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from openlink.recovery import FederationFailureEvent
from openlink.security import (
    EventAuthenticationError, sign_event_schedule, verify_event_schedule,
)


def keypair():
    private = Ed25519PrivateKey.generate()
    private_bytes = private.private_bytes(
        serialization.Encoding.Raw, serialization.PrivateFormat.Raw,
        serialization.NoEncryption(),
    )
    public_bytes = private.public_key().public_bytes(
        serialization.Encoding.Raw, serialization.PublicFormat.Raw,
    )
    return private_bytes, public_bytes


def sample_events():
    return (
        FederationFailureEvent(2, "domain_down", "domain-b"),
        FederationFailureEvent(4, "domain_up", "domain-b"),
    )


def test_ed25519_schedule_signature_verifies_and_is_deterministic():
    private, public = keypair()
    envelope = sign_event_schedule("operator-a", 1, 100, 200, sample_events(), private)
    first = verify_event_schedule(envelope, {"operator-a": public}, now=150)
    assert first == verify_event_schedule(envelope, {"operator-a": public}, now=150)


def test_untrusted_producer_is_rejected():
    private, _ = keypair()
    envelope = sign_event_schedule("operator-a", 1, 100, 200, sample_events(), private)
    with pytest.raises(EventAuthenticationError, match="not trusted"):
        verify_event_schedule(envelope, {}, now=150)


def test_modified_event_is_rejected():
    private, public = keypair()
    envelope = sign_event_schedule("operator-a", 1, 100, 200, sample_events(), private)
    altered = replace(envelope, events=(FederationFailureEvent(2, "domain_up", "domain-b"),))
    with pytest.raises(EventAuthenticationError, match="signature is invalid"):
        verify_event_schedule(altered, {"operator-a": public}, now=150)


@pytest.mark.parametrize("now", [99, 200])
def test_expired_or_not_yet_valid_schedule_is_rejected(now):
    private, public = keypair()
    envelope = sign_event_schedule("operator-a", 1, 100, 200, sample_events(), private)
    with pytest.raises(EventAuthenticationError, match="validity window"):
        verify_event_schedule(envelope, {"operator-a": public}, now=now)


def test_invalid_key_sizes_are_rejected():
    with pytest.raises(ValueError, match="32"):
        sign_event_schedule("operator-a", 1, 100, 200, sample_events(), b"short")


def test_public_verifier_never_bypasses_schedule_expiry():
    private, public = keypair()
    envelope = sign_event_schedule("operator-a", 1, 100, 200, sample_events(), private)
    with pytest.raises(EventAuthenticationError, match="validity window"):
        verify_event_schedule(envelope, {"operator-a": public}, now=250)
