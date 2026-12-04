from dataclasses import replace

import pytest

from openlink.raft import NoQuorumError
from openlink.recovery import run_federation_recovery
from openlink.replication import ReplicatedCheckpointStore, ReplicatedStateDivergenceError
from openlink.storage import SQLiteCheckpointStore
from test_recovery import make_message, make_registry, make_topology


def paths(tmp_path):
    nodes = ("n1", "n2", "n3")
    raft = {node: tmp_path / f"{node}-raft.sqlite3" for node in nodes}
    checkpoints = {node: tmp_path / f"{node}-checkpoints.sqlite3" for node in nodes}
    return nodes, raft, checkpoints


def paused(step=1):
    return run_federation_recovery(
        make_topology(), make_registry(), make_message(), max_step=step,
    ).checkpoint


def test_checkpoint_is_replicated_to_quorum_and_persisted_per_node(tmp_path):
    nodes, raft_paths, checkpoint_paths = paths(tmp_path)
    with ReplicatedCheckpointStore(
        nodes, raft_database_paths=raft_paths,
        checkpoint_database_paths=checkpoint_paths,
    ) as replicated:
        replicated.elect("n1")
        version = replicated.save(
            paused(), expected_version=None, event_cursor=0,
            event_schedule_hash="a" * 64,
        )
        assert version == 1
        for node in nodes:
            state = replicated.load(node, "recovery-001")
            assert state.version == 1
            assert state.checkpoint == paused()


def test_minority_cannot_commit_checkpoint_and_majority_repairs_isolated_replica(tmp_path):
    nodes, raft_paths, checkpoint_paths = paths(tmp_path)
    with ReplicatedCheckpointStore(
        nodes, raft_database_paths=raft_paths,
        checkpoint_database_paths=checkpoint_paths,
    ) as replicated:
        replicated.elect("n1")
        first = paused(1)
        replicated.save(first, expected_version=None, event_cursor=0)
        replicated.set_partitions((("n1",), ("n2", "n3")))
        with pytest.raises(NoQuorumError):
            replicated.save(paused(2), expected_version=1, event_cursor=0)
        assert replicated.load("n1", "recovery-001").version == 1
        replicated.cluster.leader_id = None
        replicated.elect("n2")
        second = paused(2)
        assert replicated.save(second, expected_version=1, event_cursor=0) == 2
        assert replicated.load("n2", "recovery-001").checkpoint == second
        assert replicated.load("n3", "recovery-001").checkpoint == second
        replicated.heal()
        replicated.synchronize()
        assert replicated.load("n1", "recovery-001").checkpoint == second
        assert replicated.load("n1", "recovery-001").version == 2


def test_replicated_terminal_checkpoint_and_outbox_are_applied_atomically(tmp_path):
    nodes, raft_paths, checkpoint_paths = paths(tmp_path)
    delivered = run_federation_recovery(make_topology(), make_registry(), make_message())
    with ReplicatedCheckpointStore(
        nodes, raft_database_paths=raft_paths,
        checkpoint_database_paths=checkpoint_paths,
    ) as replicated:
        replicated.elect("n1")
        replicated.save(
            delivered.checkpoint, expected_version=None, delivered=True,
            event_cursor=0, outbox_destination="domain-c",
            protected_outbox_payload=b"encrypted-payload",
            outbox_idempotency_key=delivered.checkpoint.message_id,
        )
        for node in nodes:
            state = replicated.load(node, "recovery-001")
            assert state.delivered
            assert replicated.stores[node].outbox_status("recovery-001") == "pending"


def test_replicated_log_and_checkpoint_state_survive_cluster_restart(tmp_path):
    nodes, raft_paths, checkpoint_paths = paths(tmp_path)
    with ReplicatedCheckpointStore(
        nodes, raft_database_paths=raft_paths,
        checkpoint_database_paths=checkpoint_paths,
    ) as replicated:
        replicated.elect("n1")
        replicated.save(paused(), expected_version=None, event_cursor=0)
    with ReplicatedCheckpointStore(
        nodes, raft_database_paths=raft_paths,
        checkpoint_database_paths=checkpoint_paths,
    ) as restarted:
        assert restarted.cluster.leader_id is None
        restarted.elect("n2")
        restarted.synchronize()
        assert all(
            restarted.load(node, "recovery-001").version == 1 for node in nodes
        )
