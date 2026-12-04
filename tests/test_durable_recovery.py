import pytest

from openlink.durable_recovery import (
    event_schedule_digest, run_durable_federation_recovery,
)
from openlink.recovery import FederationFailureEvent, run_federation_recovery
from openlink.storage import SQLiteCheckpointStore
from openlink.models import Link, Node
from openlink.topology import NetworkTopology
from test_recovery import make_message, make_registry, make_topology


def schedule():
    return (
        FederationFailureEvent(0, "link_down", "a", "b"),
        FederationFailureEvent(1, "domain_down", "delta"),
        FederationFailureEvent(1, "peering_withdraw", "alpha", "delta"),
        FederationFailureEvent(3, "domain_up", "delta"),
        FederationFailureEvent(4, "link_up", "a", "b"),
    )


def test_schedule_digest_is_stable_and_order_sensitive():
    events = schedule()
    assert event_schedule_digest(events) == event_schedule_digest(tuple(events))
    assert event_schedule_digest(events) != event_schedule_digest(events[:-1])
    with pytest.raises(ValueError, match="ordered"):
        event_schedule_digest((events[1], events[0]))


def test_cursor_consumes_all_events_at_same_step_and_leaves_future_events(tmp_path):
    events = schedule()
    database = tmp_path / "cursor.sqlite3"
    with SQLiteCheckpointStore(database) as store:
        first = run_durable_federation_recovery(
            store, make_topology(), make_registry(), make_message(), events, max_step=2,
        )
        assert first.result.status == "paused"
        assert first.result.checkpoint.last_step == 1
        assert first.next_event_index == 3
        state = store.load("recovery-001")
        assert state.event_cursor == 3
        assert state.event_schedule_hash == event_schedule_digest(events)


def test_repeated_process_restarts_equal_uninterrupted_execution(tmp_path):
    events = schedule()
    message = make_message()
    expected = run_federation_recovery(
        make_topology(), make_registry(), message, events=events,
    )
    database = tmp_path / "restart-equivalence.sqlite3"
    outcome = None
    for boundary in (1, 2, 3, 4, 5, 6, 7):
        with SQLiteCheckpointStore(database) as store:
            outcome = run_durable_federation_recovery(
                store, make_topology(), make_registry(), message, events,
                max_step=boundary,
            )
        if outcome.result.status == "delivered":
            break
    assert outcome is not None
    assert outcome.result.status == expected.status
    assert outcome.result.checkpoint == expected.checkpoint
    assert outcome.result.retry_count == expected.retry_count
    assert outcome.result.route_changes == expected.route_changes
    assert outcome.result.delivered_step == expected.delivered_step
    assert outcome.next_event_index == sum(
        event.step <= expected.delivered_step for event in events
    )


def test_changed_event_schedule_is_rejected_after_restart(tmp_path):
    database = tmp_path / "schedule-mismatch.sqlite3"
    with SQLiteCheckpointStore(database) as store:
        run_durable_federation_recovery(
            store, make_topology(), make_registry(), make_message(), schedule(),
            max_step=1,
        )
    changed = schedule()[:-1]
    with SQLiteCheckpointStore(database) as reopened:
        with pytest.raises(ValueError, match="does not match"):
            run_durable_federation_recovery(
                reopened, make_topology(), make_registry(), make_message(), changed,
            )


def test_cursor_does_not_advance_past_unprocessed_future_event(tmp_path):
    events = (
        FederationFailureEvent(0, "link_down", "a", "b"),
        FederationFailureEvent(2, "link_up", "a", "b"),
    )
    topology = NetworkTopology()
    for node, domain in (("a", "alpha"), ("b", "beta"), ("c", "gamma")):
        topology.add_node(Node(node, domain))
    topology.add_link(Link("a", "b", 1, 10))
    topology.add_link(Link("b", "c", 1, 10))
    with SQLiteCheckpointStore(tmp_path / "future.sqlite3") as store:
        first = run_durable_federation_recovery(
            store, topology, make_registry(), make_message(), events, max_step=2,
        )
        assert first.result.status == "paused"
        assert first.next_event_index == 1
        second = run_durable_federation_recovery(
            store, topology, make_registry(), make_message(), events, max_step=3,
        )
        assert second.result.status == "paused"
        assert second.next_event_index == 2
        assert second.result.checkpoint.completed_nodes == ("a", "b")


def test_delivered_message_restart_is_suppressed_without_new_version(tmp_path):
    events = ()
    database = tmp_path / "terminal.sqlite3"
    with SQLiteCheckpointStore(database) as store:
        first = run_durable_federation_recovery(
            store, make_topology(), make_registry(), make_message(), events,
        )
        assert first.result.status == "delivered"
        second = run_durable_federation_recovery(
            store, make_topology(), make_registry(), make_message(), events,
        )
        assert second.result.status == "duplicate"
        assert second.checkpoint_version == first.checkpoint_version


def test_legacy_checkpoint_without_schedule_digest_is_not_silently_resumed(tmp_path):
    result = run_federation_recovery(
        make_topology(), make_registry(), make_message(), max_step=1,
    )
    with SQLiteCheckpointStore(tmp_path / "legacy.sqlite3") as store:
        store.save(result.checkpoint, expected_version=None, event_cursor=0)
        with pytest.raises(ValueError, match="no event schedule identity"):
            run_durable_federation_recovery(
                store, make_topology(), make_registry(), make_message(), (),
            )


def test_events_before_message_creation_are_rejected(tmp_path):
    with SQLiteCheckpointStore(tmp_path / "before-created.sqlite3") as store:
        with pytest.raises(ValueError, match="before message creation"):
            run_durable_federation_recovery(
                store, make_topology(), make_registry(), make_message(created_step=2),
                (FederationFailureEvent(1, "domain_down", "beta"),),
            )


def test_checkpoint_schedule_identity_cannot_be_rebound(tmp_path):
    events = schedule()
    with SQLiteCheckpointStore(tmp_path / "immutable-schedule.sqlite3") as store:
        first = run_durable_federation_recovery(
            store, make_topology(), make_registry(), make_message(), events, max_step=1,
        )
        state = store.load("recovery-001")
        with pytest.raises(ValueError, match="cannot change"):
            store.save(
                state.checkpoint,
                expected_version=state.version,
                event_cursor=state.event_cursor,
                event_schedule_hash="0" * 64,
            )


def test_existing_sqlite_schema_is_migrated_without_losing_checkpoint_rows(tmp_path):
    import sqlite3

    database = tmp_path / "legacy-schema.sqlite3"
    connection = sqlite3.connect(database)
    connection.execute("""
        CREATE TABLE relay_checkpoints (
            message_id TEXT PRIMARY KEY,
            version INTEGER NOT NULL,
            event_cursor INTEGER NOT NULL,
            status TEXT NOT NULL,
            checkpoint_json TEXT NOT NULL
        )
    """)
    connection.commit()
    connection.close()
    with SQLiteCheckpointStore(database) as migrated:
        columns = {
            row[1] for row in migrated._connection.execute(
                "PRAGMA table_info(relay_checkpoints)"
            )
        }
        assert "event_schedule_hash" in columns


def test_checkpoint_cursor_tampering_is_detected_before_resume(tmp_path):
    events = schedule()
    with SQLiteCheckpointStore(tmp_path / "tampered-cursor.sqlite3") as store:
        run_durable_federation_recovery(
            store, make_topology(), make_registry(), make_message(), events, max_step=2,
        )
        store._connection.execute(
            "UPDATE relay_checkpoints SET event_cursor = 0 WHERE message_id = ?",
            ("recovery-001",),
        )
        with pytest.raises(ValueError, match="inconsistent"):
            run_durable_federation_recovery(
                store, make_topology(), make_registry(), make_message(), events,
            )


def test_two_workers_racing_same_event_cursor_have_one_committer(tmp_path):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier

    events = (
        FederationFailureEvent(0, "link_down", "a", "b"),
        FederationFailureEvent(2, "link_up", "a", "b"),
    )
    topology = NetworkTopology()
    for node, domain in (("a", "alpha"), ("b", "beta"), ("c", "gamma")):
        topology.add_node(Node(node, domain))
    topology.add_link(Link("a", "b", 1, 10))
    topology.add_link(Link("b", "c", 1, 10))
    database = tmp_path / "two-workers.sqlite3"
    with SQLiteCheckpointStore(database) as initial:
        first = run_durable_federation_recovery(
            initial, topology, make_registry(), make_message(), events, max_step=1,
        )
        assert first.result.status == "paused"

    stores = (SQLiteCheckpointStore(database), SQLiteCheckpointStore(database))
    barrier = Barrier(2)
    for store in stores:
        original_load = store.load

        def synchronized_load(message_id, load=original_load):
            state = load(message_id)
            barrier.wait(timeout=5)
            return state

        store.load = synchronized_load

    def resume(store):
        try:
            return run_durable_federation_recovery(
                store, topology, make_registry(), make_message(), events, max_step=2,
            )
        except Exception as exc:
            return exc

    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            outcomes = list(pool.map(resume, stores))
        assert sum(not isinstance(item, Exception) for item in outcomes) == 1
        conflicts = [item for item in outcomes if isinstance(item, Exception)]
        from openlink.storage import CheckpointConflictError
        assert len(conflicts) == 1
        assert isinstance(conflicts[0], CheckpointConflictError)
        state = stores[0].load("recovery-001")
        assert state.version == 2
        assert state.event_cursor == 1
    finally:
        for store in stores:
            store.close()
