import multiprocessing
import os
from dataclasses import replace

import pytest

from openlink.recovery import run_federation_recovery
from openlink.storage import CheckpointConflictError, SQLiteCheckpointStore
from test_recovery import make_message, make_registry, make_topology


def delivered_checkpoint():
    result = run_federation_recovery(make_topology(), make_registry(), make_message())
    assert result.delivered
    return result.checkpoint


def _commit_then_terminate(database, checkpoint):
    store = SQLiteCheckpointStore(database)
    store.save(checkpoint, expected_version=None, delivered=True)
    os._exit(23)


def test_store_enables_wal_and_full_synchronous_mode(tmp_path):
    with SQLiteCheckpointStore(tmp_path / "durability.sqlite3") as store:
        assert store._connection.execute("PRAGMA journal_mode").fetchone()[0].lower() == "wal"
        assert store._connection.execute("PRAGMA synchronous").fetchone()[0] == 2
        assert store._connection.execute("PRAGMA fullfsync").fetchone()[0] == 1
        assert store._connection.execute("PRAGMA checkpoint_fullfsync").fetchone()[0] == 1


def test_outbox_is_committed_with_terminal_checkpoint_and_receipt(tmp_path):
    checkpoint = delivered_checkpoint()
    with SQLiteCheckpointStore(tmp_path / "outbox.sqlite3") as store:
        store.save(
            checkpoint, expected_version=None, delivered=True,
            outbox_destination="destination-domain",
            protected_outbox_payload=b"encrypted-payload",
            outbox_idempotency_key=checkpoint.message_id,
        )
        assert store.is_delivered(checkpoint.message_id)
        assert store.outbox_status(checkpoint.message_id) == "pending"


def test_outbox_claim_retry_and_acknowledgement_keep_stable_idempotency_key(tmp_path):
    checkpoint = delivered_checkpoint()
    with SQLiteCheckpointStore(tmp_path / "outbox-lease.sqlite3") as store:
        store.save(
            checkpoint, expected_version=None, delivered=True,
            outbox_destination="destination-domain",
            protected_outbox_payload=b"ciphertext",
            outbox_idempotency_key=checkpoint.message_id,
        )
        first = store.claim_outbox("worker-a", now=100, lease_seconds=10)
        assert len(first) == 1
        assert first[0].attempts == 1
        assert first[0].protected_payload == b"ciphertext"
        assert store.claim_outbox("worker-b", now=105, lease_seconds=10) == ()
        second = store.claim_outbox("worker-b", now=110, lease_seconds=10)
        assert len(second) == 1
        assert second[0].attempts == 2
        assert second[0].idempotency_key == checkpoint.message_id
        with pytest.raises(CheckpointConflictError):
            store.acknowledge_outbox(checkpoint.message_id, "worker-a")
        store.acknowledge_outbox(checkpoint.message_id, "worker-b")
        assert store.outbox_status(checkpoint.message_id) == "delivered"
        assert store.claim_outbox("worker-c", now=200, lease_seconds=10) == ()


def test_outbox_insert_failure_rolls_back_checkpoint_and_receipt(tmp_path):
    checkpoint = delivered_checkpoint()
    other = replace(checkpoint, message_id="other-message")
    with SQLiteCheckpointStore(tmp_path / "outbox-rollback.sqlite3") as store:
        store.save(
            checkpoint, expected_version=None, delivered=True,
            outbox_destination="domain-a", protected_outbox_payload=b"cipher-a",
            outbox_idempotency_key="shared-key",
        )
        with pytest.raises(Exception):
            store.save(
                other, expected_version=None, delivered=True,
                outbox_destination="domain-b", protected_outbox_payload=b"cipher-b",
                outbox_idempotency_key="shared-key",
            )
        assert store.load("other-message") is None
        assert not store.is_delivered("other-message")
        assert store.outbox_status("other-message") is None


def test_committed_transaction_survives_abrupt_process_termination(tmp_path):
    database = str(tmp_path / "abrupt-exit.sqlite3")
    checkpoint = delivered_checkpoint()
    context = multiprocessing.get_context("fork")
    process = context.Process(target=_commit_then_terminate, args=(database, checkpoint))
    process.start()
    process.join(timeout=10)
    assert process.exitcode == 23
    with SQLiteCheckpointStore(database) as reopened:
        assert reopened.is_delivered(checkpoint.message_id)
        assert reopened.load(checkpoint.message_id).delivered


def _begin_uncommitted_transaction_then_terminate(database):
    import sqlite3

    connection = sqlite3.connect(database, isolation_level=None)
    connection.execute("CREATE TABLE IF NOT EXISTS crash_probe (value TEXT PRIMARY KEY)")
    connection.execute("BEGIN IMMEDIATE")
    connection.execute("INSERT INTO crash_probe(value) VALUES ('not-committed')")
    os._exit(24)


def test_uncommitted_transaction_is_rolled_back_after_abrupt_process_exit(tmp_path):
    database = str(tmp_path / "uncommitted-exit.sqlite3")
    with SQLiteCheckpointStore(database) as store:
        store._connection.execute(
            "CREATE TABLE crash_probe (value TEXT PRIMARY KEY)"
        )
    context = multiprocessing.get_context("fork")
    process = context.Process(
        target=_begin_uncommitted_transaction_then_terminate, args=(database,),
    )
    process.start()
    process.join(timeout=10)
    assert process.exitcode == 24
    with SQLiteCheckpointStore(database) as reopened:
        assert reopened._connection.execute(
            "SELECT value FROM crash_probe"
        ).fetchall() == []


def test_outbox_stores_only_aes_gcm_protected_payload(tmp_path):
    from openlink.payload_crypto import protect_outbox_payload, unprotect_outbox_payload

    key = b"e" * 32
    plaintext = b"highly confidential federation message"
    message_id = "protected-message"
    destination = "domain-d"
    protected = protect_outbox_payload(plaintext, key, message_id, destination)
    with SQLiteCheckpointStore(tmp_path / "protected-outbox.sqlite3") as store:
        checkpoint = replace(delivered_checkpoint(), message_id=message_id)
        store.save(
            checkpoint, expected_version=None, delivered=True,
            outbox_destination=destination, protected_outbox_payload=protected,
            outbox_idempotency_key=message_id,
        )
        stored = store.claim_outbox("worker", now=1, lease_seconds=10)[0]
        assert stored.protected_payload == protected
        assert plaintext not in stored.protected_payload
        assert unprotect_outbox_payload(
            stored.protected_payload, key, message_id, destination,
        ) == plaintext
