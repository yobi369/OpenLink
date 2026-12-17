import pytest

from openlink.payload_crypto import (
    PayloadProtectionError, protect_outbox_payload, unprotect_outbox_payload,
)


def test_aes_gcm_round_trip_and_randomized_nonces():
    key = b"k" * 32
    first = protect_outbox_payload(b"private message", key, "msg-1", "domain-b")
    second = protect_outbox_payload(b"private message", key, "msg-1", "domain-b")
    assert first != second
    assert unprotect_outbox_payload(first, key, "msg-1", "domain-b") == b"private message"
    assert unprotect_outbox_payload(second, key, "msg-1", "domain-b") == b"private message"


def test_ciphertext_cannot_be_moved_to_another_message_or_destination():
    key = b"k" * 32
    protected = protect_outbox_payload(b"private", key, "msg-1", "domain-b")
    with pytest.raises(PayloadProtectionError):
        unprotect_outbox_payload(protected, key, "msg-2", "domain-b")
    with pytest.raises(PayloadProtectionError):
        unprotect_outbox_payload(protected, key, "msg-1", "domain-c")


def test_tampering_and_wrong_key_are_rejected():
    protected = protect_outbox_payload(b"private", b"k" * 32, "msg-1", "domain-b")
    changed = protected[:-1] + bytes([protected[-1] ^ 1])
    with pytest.raises(PayloadProtectionError):
        unprotect_outbox_payload(changed, b"k" * 32, "msg-1", "domain-b")
    with pytest.raises(PayloadProtectionError):
        unprotect_outbox_payload(protected, b"x" * 32, "msg-1", "domain-b")


def test_invalid_key_and_truncated_ciphertext_are_rejected():
    with pytest.raises(ValueError, match="32 bytes"):
        protect_outbox_payload(b"data", b"short", "msg", "domain")
    with pytest.raises(PayloadProtectionError, match="truncated"):
        unprotect_outbox_payload(b"short", b"k" * 32, "msg", "domain")
