from openlink.recovery import run_federation_recovery
from openlink.replication import NetworkedReplicatedCheckpointStore
from test_recovery import make_message, make_registry, make_topology
from test_raft_runtime import _runtime_set


def checkpoint(step=None):
    kwargs = {"max_step": step} if step is not None else {}
    return run_federation_recovery(
        make_topology(), make_registry(), make_message(), **kwargs,
    ).checkpoint


def checkpoint_paths(tmp_path):
    return {
        node: tmp_path / f"{node}-networked-checkpoints.sqlite3"
        for node in ("node-a", "node-b", "node-c")
    }


def test_networked_checkpoint_state_machine_applies_committed_entries_per_node(tmp_path):
    runtimes = _runtime_set(tmp_path)
    with NetworkedReplicatedCheckpointStore(
        runtimes, checkpoint_database_paths=checkpoint_paths(tmp_path),
    ) as replicated:
        leader = replicated.wait_for_leader()
        assert replicated.leader_id == leader

        assert replicated.save(
            checkpoint(1), expected_version=None, event_cursor=0,
            event_schedule_hash="a" * 64,
        ) == 1
        assert replicated.wait_for_commit(1, require_all=True, timeout=8) == 3

        for node_id in runtimes:
            state = replicated.load(node_id, "recovery-001")
            assert state is not None
            assert state.version == 1
            assert state.event_schedule_hash == "a" * 64
            assert state.checkpoint == checkpoint(1)

        replicated.accept_authenticated_schedule("operator-a", 1, "b" * 64)
        assert replicated.wait_for_commit(2, require_all=True, timeout=8) == 3
        assert all(
            replicated.stores[node_id].has_authenticated_schedule(
                "operator-a", 1, "b" * 64,
            )
            for node_id in runtimes
        )

        assert replicated.save(
            checkpoint(2), expected_version=1, event_cursor=1,
            event_schedule_hash="a" * 64,
        ) == 2
        assert replicated.wait_for_commit(3, require_all=True, timeout=8) == 3
        assert all(
            replicated.load(node_id, "recovery-001").version == 2
            for node_id in runtimes
        )


def test_networked_checkpoint_outbox_is_applied_only_after_quorum_commit(tmp_path):
    runtimes = _runtime_set(tmp_path)
    delivered = checkpoint()
    with NetworkedReplicatedCheckpointStore(
        runtimes, checkpoint_database_paths=checkpoint_paths(tmp_path),
    ) as replicated:
        replicated.wait_for_leader()
        replicated.save(
            delivered, expected_version=None, delivered=True,
            outbox_destination="domain-c",
            protected_outbox_payload=b"encrypted-networked-payload",
            outbox_idempotency_key=delivered.message_id,
        )
        assert replicated.wait_for_commit(1, require_all=True, timeout=8) == 3
        for node_id in runtimes:
            assert replicated.load(node_id, delivered.message_id).delivered
            assert replicated.stores[node_id].outbox_status(delivered.message_id) == "pending"


def test_networked_checkpoint_state_replays_after_node_restart(tmp_path):
    paths = checkpoint_paths(tmp_path)
    first_runtimes = _runtime_set(tmp_path)
    with NetworkedReplicatedCheckpointStore(
        first_runtimes, checkpoint_database_paths=paths,
    ) as replicated:
        replicated.wait_for_leader()
        replicated.save(checkpoint(1), expected_version=None, event_cursor=0)
        assert replicated.wait_for_commit(1, require_all=True, timeout=8) == 3

    restarted_runtimes = _runtime_set(tmp_path)
    with NetworkedReplicatedCheckpointStore(
        restarted_runtimes, checkpoint_database_paths=paths,
    ) as restarted:
        restarted.wait_for_leader(timeout=8)
        assert restarted.wait_for_commit(1, require_all=True, timeout=8) == 3
        assert all(
            restarted.load(node_id, "recovery-001").version == 1
            for node_id in restarted_runtimes
        )


def test_networked_checkpoint_state_machine_continues_after_leader_stops(tmp_path):
    runtimes = _runtime_set(tmp_path)
    replicated = NetworkedReplicatedCheckpointStore(
        runtimes, checkpoint_database_paths=checkpoint_paths(tmp_path),
    )
    try:
        replicated.start()
        old_leader_id = replicated.wait_for_leader()
        replicated.save(checkpoint(1), expected_version=None, event_cursor=0)
        assert replicated.wait_for_commit(1, require_all=True, timeout=8) == 3

        # Stop the former leader process; the remaining two nodes retain quorum.
        replicated.runtimes[old_leader_id].stop()
        new_leader_id = replicated.wait_for_leader(timeout=8)
        assert new_leader_id != old_leader_id
        assert replicated.save(checkpoint(2), expected_version=1, event_cursor=1) == 2
        assert replicated.wait_for_commit(2, require_all=False, timeout=8) == 2

        for node_id in set(runtimes) - {old_leader_id}:
            state = replicated.load(node_id, "recovery-001")
            assert state.version == 2
            assert state.checkpoint == checkpoint(2)
    finally:
        replicated.close()


def test_networked_outbox_operations_require_one_observable_leader(tmp_path):
    runtimes = _runtime_set(tmp_path)
    replicated = NetworkedReplicatedCheckpointStore(
        runtimes, checkpoint_database_paths=checkpoint_paths(tmp_path),
    )
    try:
        import pytest

        with pytest.raises(RuntimeError, match="single observable Raft leader"):
            replicated.claim_outbox("worker-a")
        with pytest.raises(RuntimeError, match="started and open"):
            replicated.save(checkpoint(1), expected_version=None)
    finally:
        replicated.close()
