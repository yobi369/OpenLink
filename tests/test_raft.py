import pytest

from openlink.raft import NoQuorumError, RaftCluster


def cluster():
    return RaftCluster(("n1", "n2", "n3"))


def test_leader_commits_entry_only_after_majority_replication():
    raft = cluster()
    assert raft.elect("n1") == "n1"
    entry = raft.propose(b"event:domain-down")
    assert entry.index == 1
    assert all(len(raft.committed_entries(node)) == 1 for node in ("n1", "n2", "n3"))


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
