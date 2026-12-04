import pytest

from openlink.storage import (
    CheckpointConflictError, CorruptCheckpointError, DuplicateDeliveryError,
    SQLiteCheckpointStore,
)
from test_recovery import make_message, make_registry, make_topology
from openlink.recovery import run_federation_recovery


def paused_checkpoint():
    result = run_federation_recovery(
        make_topology(), make_registry(), make_message(), max_step=1,
    )
    assert result.status == "paused"
    return result.checkpoint


def test_checkpoint_survives_close_reopen_and_resumes_without_replaying_hop(tmp_path):
    database = tmp_path / "openlink.sqlite3"
    checkpoint = paused_checkpoint()
    with SQLiteCheckpointStore(database) as store:
        assert store.save(checkpoint, expected_version=None, event_cursor=0) == 1
    with SQLiteCheckpointStore(database) as reopened:
        stored = reopened.load("recovery-001")
        assert stored is not None and stored.version == 1
        assert stored.checkpoint == checkpoint
        resumed = run_federation_recovery(
            make_topology(), make_registry(), make_message(), checkpoint=stored.checkpoint,
        )
        assert resumed.status == "delivered"
        assert resumed.checkpoint.completed_nodes == ("a", "b", "c")
        assert [hop.from_node for hop in resumed.checkpoint.hop_trace] == ["a", "b"]


def test_delivery_checkpoint_and_dedup_receipt_commit_atomically(tmp_path):
    result = run_federation_recovery(make_topology(), make_registry(), make_message())
    assert result.delivered
    with SQLiteCheckpointStore(tmp_path / "delivery.sqlite3") as store:
        assert store.save(
            result.checkpoint, expected_version=None, delivered=True,
        ) == 1
        stored = store.load("recovery-001")
        assert stored is not None and stored.delivered
        assert "recovery-001" in stored.seen_message_ids
        assert store.is_delivered("recovery-001")
        with pytest.raises(DuplicateDeliveryError):
            store.save(result.checkpoint, expected_version=1, delivered=True)
        with pytest.raises(DuplicateDeliveryError):
            store.save(result.checkpoint, expected_version=1, delivered=False)
        assert store.load("recovery-001").delivered
        assert store.load("recovery-001").version == 1


def test_compare_and_swap_rejects_stale_checkpoint_writer(tmp_path):
    database = tmp_path / "cas.sqlite3"
    checkpoint = paused_checkpoint()
    with SQLiteCheckpointStore(database) as first, SQLiteCheckpointStore(database) as second:
        assert first.save(checkpoint, expected_version=None) == 1
        assert second.save(checkpoint, expected_version=1) == 2
        with pytest.raises(CheckpointConflictError):
            first.save(checkpoint, expected_version=1)


def test_event_cursor_is_persisted_with_checkpoint(tmp_path):
    with SQLiteCheckpointStore(tmp_path / "cursor.sqlite3") as store:
        store.save(paused_checkpoint(), expected_version=None, event_cursor=3)
        assert store.load("recovery-001").event_cursor == 3


def test_corrupt_checkpoint_is_reported(tmp_path):
    with SQLiteCheckpointStore(tmp_path / "corrupt.sqlite3") as store:
        store.save(paused_checkpoint(), expected_version=None)
        store._connection.execute(
            "UPDATE relay_checkpoints SET checkpoint_json = '{broken' WHERE message_id = ?",
            ("recovery-001",),
        )
        with pytest.raises(CorruptCheckpointError):
            store.load("recovery-001")


def test_checkpoint_payload_does_not_contain_message_bytes(tmp_path):
    with SQLiteCheckpointStore(tmp_path / "payload.sqlite3") as store:
        store.save(paused_checkpoint(), expected_version=None)
        payload = store._connection.execute(
            "SELECT checkpoint_json FROM relay_checkpoints WHERE message_id = ?",
            ("recovery-001",),
        ).fetchone()[0]
        assert "federated payload" not in payload


def test_store_rejects_invalid_cursor_and_expected_version(tmp_path):
    with SQLiteCheckpointStore(tmp_path / "validation.sqlite3") as store:
        with pytest.raises(ValueError, match="event_cursor"):
            store.save(paused_checkpoint(), expected_version=None, event_cursor=-1)
        with pytest.raises(ValueError, match="expected_version"):
            store.save(paused_checkpoint(), expected_version=0)
