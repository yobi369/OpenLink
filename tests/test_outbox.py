from openlink.outbox import dispatch_outbox_batch
from openlink.recovery import run_federation_recovery
from openlink.storage import SQLiteCheckpointStore
from test_recovery import make_message, make_registry, make_topology


def test_outbox_dispatch_uses_stable_receiver_idempotency_key(tmp_path):
    result = run_federation_recovery(make_topology(), make_registry(), make_message())
    remote_receipts = {}

    def idempotent_receiver(destination, payload, key):
        remote_receipts.setdefault(key, (destination, payload))

    with SQLiteCheckpointStore(tmp_path / "dispatch.sqlite3") as store:
        store.save(
            result.checkpoint, expected_version=None, delivered=True,
            outbox_destination="domain-c", protected_outbox_payload=b"encrypted-envelope",
            outbox_idempotency_key=result.checkpoint.message_id,
        )
        assert dispatch_outbox_batch(
            store, idempotent_receiver, "worker-a", now=1, lease_seconds=5,
        ) == (1, 0)
        assert len(remote_receipts) == 1
        assert store.outbox_status(result.checkpoint.message_id) == "delivered"


def test_outbox_failure_is_retried_with_same_idempotency_key(tmp_path):
    result = run_federation_recovery(make_topology(), make_registry(), make_message())
    attempts = []

    def flaky_receiver(destination, payload, key):
        attempts.append(key)
        if len(attempts) == 1:
            raise RuntimeError("temporary remote outage")

    with SQLiteCheckpointStore(tmp_path / "dispatch-retry.sqlite3") as store:
        store.save(
            result.checkpoint, expected_version=None, delivered=True,
            outbox_destination="domain-c", protected_outbox_payload=b"ciphertext",
            outbox_idempotency_key=result.checkpoint.message_id,
        )
        assert dispatch_outbox_batch(
            store, flaky_receiver, "worker-a", now=1, lease_seconds=5,
        ) == (0, 1)
        assert store.outbox_status(result.checkpoint.message_id) == "pending"
        assert dispatch_outbox_batch(
            store, flaky_receiver, "worker-b", now=2, lease_seconds=5,
        ) == (1, 0)
        assert attempts == [result.checkpoint.message_id, result.checkpoint.message_id]
