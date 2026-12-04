from concurrent.futures import ThreadPoolExecutor
import sqlite3
import threading

import pytest

from openlink.storage import (
    CheckpointConflictError, SQLiteCheckpointStore,
)
from test_recovery import make_message, make_registry, make_topology
from openlink.recovery import run_federation_recovery


def paused_checkpoint():
    result = run_federation_recovery(
        make_topology(), make_registry(), make_message(), max_step=1,
    )
    assert result.status == "paused"
    return result.checkpoint


def test_two_connections_competing_for_same_version_have_one_winner(tmp_path):
    database = tmp_path / "competing.sqlite3"
    checkpoint = paused_checkpoint()
    first = SQLiteCheckpointStore(database)
    second = SQLiteCheckpointStore(database)
    first.save(checkpoint, expected_version=None)
    barrier = threading.Barrier(2)

    def update(store):
        barrier.wait(timeout=5)
        try:
            return store.save(checkpoint, expected_version=1)
        except CheckpointConflictError:
            return "conflict"

    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            outcomes = list(pool.map(update, (first, second)))
        assert sorted(str(item) for item in outcomes) == ["2", "conflict"]
        assert first.load("recovery-001").version == 2
    finally:
        first.close()
        second.close()


def test_failed_delivery_receipt_insert_rolls_back_checkpoint(tmp_path):
    database = tmp_path / "atomic-rollback.sqlite3"
    checkpoint = run_federation_recovery(
        make_topology(), make_registry(), make_message(),
    ).checkpoint
    with SQLiteCheckpointStore(database) as store:
        store._connection.execute("""
            CREATE TRIGGER reject_receipt BEFORE INSERT ON delivered_messages
            BEGIN SELECT RAISE(ABORT, 'injected receipt failure'); END
        """)
        with pytest.raises(sqlite3.IntegrityError, match="injected receipt failure"):
            store.save(checkpoint, expected_version=None, delivered=True)
        assert store.load("recovery-001") is None
        assert not store.is_delivered("recovery-001")


def test_repeated_close_reopen_preserves_monotonic_versions_and_progress(tmp_path):
    database = tmp_path / "restart-loop.sqlite3"
    checkpoint = paused_checkpoint()
    expected_version = None
    for expected in range(1, 21):
        with SQLiteCheckpointStore(database) as store:
            actual = store.save(
                checkpoint, expected_version=expected_version, event_cursor=expected,
            )
            assert actual == expected
            expected_version = actual
        with SQLiteCheckpointStore(database) as reopened:
            state = reopened.load("recovery-001")
            assert state is not None
            assert state.version == expected
            assert state.event_cursor == expected
            assert state.checkpoint == checkpoint


def test_busy_timeout_and_transactional_writer_serialization(tmp_path):
    database = tmp_path / "serialized.sqlite3"
    checkpoint = paused_checkpoint()
    first = SQLiteCheckpointStore(database)
    second = SQLiteCheckpointStore(database)
    try:
        first._connection.execute("BEGIN IMMEDIATE")
        # The second connection must wait for the writer lock, then proceed
        # after the first transaction commits.
        first._connection.execute("COMMIT")
        assert first.save(checkpoint, expected_version=None) == 1
        assert second.load("recovery-001").version == 1
    finally:
        first.close()
        second.close()
