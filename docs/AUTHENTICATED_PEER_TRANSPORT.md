# Authenticated peer transport primitive

## Implemented in this milestone

OpenLink now has a bounded JSON request/response framing layer over Python TLS
sockets. The transport primitive provides:

- TLS client certificate verification and hostname verification.
- Mandatory verified client certificates on the server side (mutual TLS).
- An explicit local allowlist of peer IDs on both sides.
- A peer identity extracted from exactly one certificate URI subjectAltName:
  urn:openlink:peer:<peer-id>.
- Correlated request IDs and protocol-version checks.
- Four-byte network-order frame lengths, bounded payload sizes, finite JSON
  validation, and strict object-root validation.
- Per-connection timeouts and one request per connection.

The caller supplies preconfigured TLS contexts and a listener loop. The contexts
must trust only the intended certificate authority or authorities; certificates
must include appropriate DNS/IP subjectAltNames for TLS hostname verification
and the OpenLink URI subjectAltName for application peer identity.

## Example configuration

    import ssl
    from openlink.transport import TLSJSONPeerTransport

    client_tls = ssl.create_default_context(ssl.Purpose.SERVER_AUTH, cafile="peers-ca.pem")
    client_tls.load_cert_chain("node-a.pem", "node-a-key.pem")

    server_tls = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH)
    server_tls.load_cert_chain("node-a.pem", "node-a-key.pem")
    server_tls.load_verify_locations(cafile="peers-ca.pem")
    server_tls.verify_mode = ssl.CERT_REQUIRED

    transport = TLSJSONPeerTransport(
        "node-a",
        client_context=client_tls,
        server_context=server_tls,
        allowed_peer_ids={"node-b", "node-c"},
        timeout=3.0,
    )

An application accepts a socket from its own listener and passes it to
serve_connection. The handler receives the authenticated sender ID and a
JSON object. Outbound requests use request(peer_id, host, port, payload).

## Deliberate limitations

This is a transport primitive, not a distributed Raft implementation. It is
not yet wired into RaftCluster or ReplicatedCheckpointStore. There is no
network election timer, heartbeat scheduler, retry/backoff policy, persistent
cluster membership, joint-consensus membership change, snapshot installation,
or multi-host fault-injection result. The caller is responsible for listener
lifecycle, concurrency limits, certificate issuance/rotation/revocation, and
operational monitoring.

Do not claim production federation or multi-host consensus on the strength of
these framing and unit tests. The next integration gate is a separately hosted
three-node test harness that carries RequestVote and AppendEntries messages over
this authenticated transport and verifies quorum behavior during real network
partitions and restarts.


## Raft RPC adapter

The same transport now has a typed adapter for the two core Raft peer messages:
RequestVote and AppendEntries. The server binds the candidate/leader ID in the
message to the peer identity authenticated by the TLS certificate. Log commands
are base64-encoded inside the JSON envelope and reconstructed as validated
RaftEntry objects. The client validates response shapes and term values.

This adapter can carry real peer RPCs over a TLS socket, and tests exercise a
loopback TLS RequestVote between two independently configured node identities.
It still does not provide the distributed node runtime: there is no election
timer, heartbeat scheduler, retry/backoff, persistent peer address book,
snapshot transfer, dynamic membership, or orchestration across three live
processes. The RaftNode and SQLite state model must be wrapped in a supervised
node service before a multi-host consensus claim is justified.
