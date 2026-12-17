# Multi-process Raft runtime (experimental)

## What this milestone adds

`RaftNodeRuntime` runs one node in one Python process and communicates with peers over the mutually authenticated TLS transport:

- A TCP listener accepts one authenticated RPC per connection.
- Peer IDs are bound to certificate URI subjectAltNames and configured allowlists.
- Randomized election deadlines trigger RequestVote campaigns.
- A majority vote promotes a candidate to leader.
- Leaders send periodic AppendEntries heartbeats and log replication.
- Proposals are committed locally only after acknowledgements from a majority.
- A replacement leader can be elected when the former leader process stops.

The runtime uses the existing `RaftNode` and its optional per-node SQLite storage. Each process must use a distinct database file and a distinct certificate identity.

## Process configuration

Each process needs:
1. A stable, unique node ID.
2. Its own TLS certificate and private key.
3. The trusted peer CA certificate.
4. The addresses and IDs of every other cluster member.
5. Its own SQLite path (or an explicitly chosen in-memory node).

Example shape:

    node = RaftNode("node-a", storage=SQLiteRaftStorage("node-a.sqlite"))
    transport = TLSJSONPeerTransport(
        "node-a",
        client_context=client_tls,
        server_context=server_tls,
        allowed_peer_ids={"node-b", "node-c"},
    )
    runtime = RaftNodeRuntime(
        node,
        transport,
        ("0.0.0.0", 7400),
        {
            "node-b": ("node-b.internal", 7400),
            "node-c": ("node-c.internal", 7400),
        },
    )
    replica = NetworkedCheckpointReplica(
        runtime, checkpoint_database_path="node-a-checkpoints.sqlite",
    )
    replica.start()
    try:
        # Only the elected node accepts application writes; followers apply
        # committed commands locally as their commit index advances.
        ...
    finally:
        replica.close()

For clients, peer hostnames must match DNS/IP subjectAltNames in the remote peer certificate. Every process must configure the same member set and reciprocal peer allowlists. Protect private keys and restrict network access to the peer listener.

## Current validation

The test suite exercises the runtime at two levels. A threaded integration test starts three runtime instances with distinct TLS identities, TCP listeners, and SQLite databases. A process-level integration test starts three independent OS processes using separate certificates, listeners, and SQLite files; it verifies election, proposal replication, majority commit propagation, leader termination, replacement election, and restart/catch-up of the stopped node.

The process-level Raft test uses real TCP/TLS sockets between independent OS processes on one host. A second process-level test runs one `NetworkedCheckpointReplica` per OS process and routes peer traffic through raw TCP proxies. It drops all connections to/from the leader, verifies the isolated node cannot commit while the remaining majority commits checkpoint version 2, then heals the links and verifies conflict repair, state application, and restart/catch-up of the former leader. A separate in-process partition test injects bidirectional RPC failures at the runtime boundary. Together these tests demonstrate process isolation and controlled recovery on one host, but not cross-host routing/firewall behavior, arbitrary packet loss/reordering, physical power-loss durability, or production readiness.

## Explicit limitations and next gates

This is an experimental runtime, not a production-complete Raft implementation. In particular:

- No joint-consensus membership changes or dynamic membership.
- No snapshot installation, log compaction, or bounded log growth.
- No replication pipelining, conflict-term acceleration, retry/backoff policy, or adaptive flow control.
- No linearizable read protocol or general-purpose application state-machine transaction framework. The checkpoint-specific `NetworkedReplicatedCheckpointStore` adapter is implemented separately.
- No multi-host deployment/partition campaign or physical power-loss campaign.
- No formal verification or independent safety review.

The runtime maintains a per-follower `nextIndex` and uses AppendEntries conflict-index hints to backtrack when a follower is behind or has a conflicting uncommitted suffix. It sends the required suffix rather than retransmitting the entire log on every heartbeat. `NetworkedCheckpointReplica` is the process-local application adapter: one instance runs beside each Raft runtime and applies only its local committed prefix to its own SQLite checkpoint store. `NetworkedReplicatedCheckpointStore` remains a same-process integration harness for multi-node tests. Replication pipelining, conflict-term acceleration, snapshot installation, and log compaction are not implemented. The next engineering gate is to run the process-level scenarios on independently hosted machines, add controlled packet-loss/reordering campaigns, and validate membership, compaction, and crash durability. Do not describe this as production consensus until those gates are met.
