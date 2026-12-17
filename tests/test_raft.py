import pytest

from openlink.raft import NoQuorumError, RaftCluster, RaftStorageCorruptionError


def cluster():
    return RaftCluster(("n1", "n2", "n3"))


def test_leader_commits_entry_only_after_majority_replication():
    raft = cluster()
    assert raft.elect("n1") == "n1"
    entry = raft.propose(b"event:domain-down")
    assert entry.index == 1
    assert all(len(raft.committed_entries(node)) == 1 for node in ("n1", "n2", "n3"))


def test_follower_commit_index_never_moves_backwards_on_stale_leader_commit():
    raft = cluster()
    raft.elect("n1")
    raft.propose(b"committed-entry")
    follower = raft.nodes["n2"]
    assert follower.commit_index == 1

    accepted = follower.append_entries(
        raft.nodes["n1"].current_term,
        "n1",
        0,
        0,
        tuple(raft.nodes["n1"].log),
        0,
    )
    assert accepted is True
    assert follower.commit_index == 1


def test_minority_partition_cannot_commit_and_majority_can_elect_new_leader():
    raft = cluster()
    raft.elect("n1")
    raft.set_partitions((("n1",), ("n2", "n3")))
    with pytest.raises(NoQuorumError):
        raft.propose(b"minority-only")
    assert raft.nodes["n1"].commit_index == 0
    raft.leader_id = None
    assert raft.elect("n2") == "n2"
    raft.propose(b"majority-event")
    assert raft.committed_entries("n2")[0].command == b"majority-event"
    assert raft.nodes["n3"].commit_index == 1


def test_new_leader_overwrites_uncommitted_minority_suffix_after_heal():
    raft = cluster()
    raft.elect("n1")
    raft.set_partitions((("n1",), ("n2", "n3")))
    with pytest.raises(NoQuorumError):
        raft.propose(b"uncommitted-old-leader-entry")
    raft.leader_id = None
    raft.elect("n2")
    raft.propose(b"committed-majority-entry")
    raft.heal()
    raft.propose(b"next-entry")
    assert [entry.command for entry in raft.committed_entries("n1")] == [
        b"committed-majority-entry", b"next-entry",
    ]


def test_stale_candidate_with_shorter_log_cannot_win_majority():
    raft = cluster()
    raft.elect("n1")
    raft.propose(b"committed-entry")
    raft.nodes["n2"].log.clear()
    raft.nodes["n2"].commit_index = 0
    raft.leader_id = None
    with pytest.raises(NoQuorumError):
        raft.elect("n2")
    assert raft.nodes["n2"].role == "follower"
    assert raft.nodes["n1"].commit_index == 1
    assert raft.nodes["n3"].commit_index == 1


def test_partition_definition_must_cover_each_node_once():
    raft = cluster()
    with pytest.raises(ValueError, match="cover every node"):
        raft.set_partitions((("n1",), ("n2",)))


def test_each_raft_node_recovers_term_vote_log_and_commit_from_its_own_database(tmp_path):
    paths = {node: str(tmp_path / f"{node}.sqlite3") for node in ("n1", "n2", "n3")}
    with RaftCluster(("n1", "n2", "n3"), storage_paths=paths) as raft:
        raft.elect("n1")
        raft.propose(b"durable-event-1")
        raft.propose(b"durable-event-2")
        assert all(raft.nodes[node].commit_index == 2 for node in paths)

    with RaftCluster(("n1", "n2", "n3"), storage_paths=paths) as restarted:
        assert restarted.leader_id is None
        assert all(restarted.nodes[node].current_term == 1 for node in paths)
        assert all(restarted.nodes[node].commit_index == 2 for node in paths)
        assert all(
            [entry.command for entry in restarted.committed_entries(node)]
            == [b"durable-event-1", b"durable-event-2"]
            for node in paths
        )
        restarted.elect("n2")
        restarted.propose(b"event-after-restart")
        assert all(restarted.nodes[node].commit_index == 3 for node in paths)


def test_uncommitted_minority_entry_is_not_promoted_after_restart(tmp_path):
    paths = {node: str(tmp_path / f"{node}.sqlite3") for node in ("n1", "n2", "n3")}
    with RaftCluster(("n1", "n2", "n3"), storage_paths=paths) as raft:
        raft.elect("n1")
        raft.set_partitions((("n1",), ("n2", "n3")))
        with pytest.raises(NoQuorumError):
            raft.propose(b"minority-uncommitted")
        assert raft.nodes["n1"].commit_index == 0

    with RaftCluster(("n1", "n2", "n3"), storage_paths=paths) as restarted:
        restarted.elect("n2")
        restarted.propose(b"majority-committed")
        restarted.heal()
        restarted.propose(b"following-entry")
        assert [entry.command for entry in restarted.committed_entries("n1")] == [
            b"majority-committed", b"following-entry",
        ]


def test_persisted_raft_state_rejects_commit_index_beyond_log(tmp_path):
    paths = {node: str(tmp_path / f"{node}.sqlite3") for node in ("n1", "n2", "n3")}
    with RaftCluster(("n1", "n2", "n3"), storage_paths=paths) as raft:
        raft.elect("n1")
        raft.propose(b"committed")
    import sqlite3
    connection = sqlite3.connect(paths["n1"])
    connection.execute("UPDATE raft_state SET commit_index=9 WHERE singleton=1")
    connection.commit()
    connection.close()
    with pytest.raises(RaftStorageCorruptionError, match="persisted Raft"):
        RaftCluster(("n1", "n2", "n3"), storage_paths=paths)
