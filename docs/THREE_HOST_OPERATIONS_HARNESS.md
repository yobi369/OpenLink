# Three-host operations and fault-injection harness

## Scope and evidence boundary

This runbook makes the experimental TCP/mTLS Raft runtime executable on three
independent Linux machines. It is an operator-driven research experiment, not a
production deployment recipe. The node runner persists Raft term, vote, log and
commit index in one local SQLite database per host. It does not yet run the
checkpoint state-machine adapter or implement membership changes, snapshots,
linearizable reads, or a production service supervisor.

A successful run is evidence only for the exact hosts, network, filesystem,
kernel, Python, OpenSSL and storage profile recorded in the experiment report.
Do not describe a run on three VMs on one physical hypervisor as independent
physical failure-domain validation.

## Topology and prerequisites

Use three independently administered Linux hosts where possible:

| Node | Example private address | Peer listener |
| --- | --- | --- |
| node-a | 10.20.0.11 | TCP 7400 |
| node-b | 10.20.0.12 | TCP 7400 |
| node-c | 10.20.0.13 | TCP 7400 |

Replace the example addresses with the actual routable private addresses. Each
host needs Python 3.11 or 3.12, OpenSSL, Git, and a separate persistent local
volume. Keep the peer listener private; do not expose it to the public internet.
Permit TCP/7400 only between the three configured peers. Synchronize clocks for
evidence timestamps, although Raft election correctness must not depend on wall
clock synchronization.

Install from the same reviewed commit on every host:

    git clone https://github.com/yobi369/OpenLink.git
    cd OpenLink
    git checkout research/three-host-operations-harness
    python3 -m venv .venv
    . .venv/bin/activate
    python -m pip install --upgrade pip
    python -m pip install -e .

Record `git rev-parse HEAD`, `python --version`, `openssl version`,
`uname -a`, filesystem/mount details, and the SQLite version on every host.
Do not use a shared SQLite file or network filesystem for Raft state.

## Mutual-TLS identity provisioning

Use a dedicated test CA. Keep its private key offline and do not copy it to the
nodes. Issue one certificate and private key per node. Each leaf certificate
must include:
- A URI SAN exactly identifying its node, such as
  `urn:openlink:peer:node-a`.
- A DNS SAN or IP SAN matching the hostname/IP used by every peer to connect.
- Client Authentication and Server Authentication extended key usages.
- A short validity period appropriate for the experiment.

Example OpenSSL extension file for node-a (repeat with the appropriate identity
and SAN values for each node):

    basicConstraints = critical,CA:FALSE
    keyUsage = critical,digitalSignature,keyEncipherment
    extendedKeyUsage = serverAuth,clientAuth
    subjectAltName = @alt_names
    [alt_names]
    DNS.1 = node-a.internal
    IP.1 = 10.20.0.11
    URI.1 = urn:openlink:peer:node-a

Generate each private key on its own host where possible. Generate a CSR, have
the offline CA sign it, and install the resulting leaf certificate and CA
certificate with restrictive permissions. Private keys should be readable only
by the account running the process (for example mode 0600). Never commit keys,
CSRs containing private data, certificates, or experiment secrets to Git.
Verify each certificate before starting:

    openssl verify -CAfile ca.pem node-a.pem
    openssl x509 -in node-a.pem -noout -subject -issuer -ext subjectAltName -ext extendedKeyUsage

Every node must trust the same CA and allow exactly the other two peer IDs.
Hostname verification is enabled by the runtime: peer address hostnames must
match the certificate DNS/IP SAN. Do not work around a mismatch by disabling
verification.

## Per-node configuration

Create a private JSON file on each host. Use absolute paths for the database,
CA, certificate and private key. Example for node-a:

    {
      "node_id": "node-a",
      "bind_host": "0.0.0.0",
      "bind_port": 7400,
      "database": "/var/lib/openlink/node-a-raft.sqlite3",
      "ca_file": "/etc/openlink/ca.pem",
      "certificate_file": "/etc/openlink/node-a.pem",
      "private_key_file": "/etc/openlink/node-a-key.pem",
      "peers": {
        "node-b": {"host": "node-b.internal", "port": 7400},
        "node-c": {"host": "node-c.internal", "port": 7400}
      }
    }

For node-b and node-c, change the local node ID, bind host, database, certificate
and key paths. Every node's peer map must list the same two other members and
use the actual names/IPs present in their certificates. Create the database
directory on the dedicated persistent volume before launch.

Start one foreground process per host in a terminal and keep the terminal session open:

    .venv/bin/python scripts/run_raft_node.py --config /etc/openlink/node-a.json

The process emits JSON status lines. It accepts one JSON command per stdin line:

    {"op":"status"}
    {"op":"propose","command":{"experiment":"baseline","sequence":1}}

A proposal is accepted only by the elected leader and only when a majority
acknowledges replication. A successful response means the leader committed the
entry; wait for the next heartbeat and query all three nodes before recording
the cluster-wide committed index. A follower's `status` response reports its
local commit index. A proposal error is not a commit. Preserve the complete
stdout/stderr stream from each node.

The control interface is local stdin/stdout, not a network API. Keep stdin open:
EOF on stdin stops the process. This foreground runner is not a systemd-ready
daemon. Do not bind a remote management socket or expose a shell/control port
to the network.

## Baseline and fault campaign

1. Start all three nodes and wait for exactly one leader to emerge.
2. Send a baseline proposal through the leader's local stdin. Record its
   successful committed response and then collect status from all nodes.
3. Stop the campaign if terms increase continuously, multiple nodes claim
   leadership for a sustained period, or status cannot be collected.
4. From the elected leader's host, block peer TCP/7400 traffic to both followers
   in both directions using the host/network firewall. Keep the two followers
   connected to each other. Use an isolated test network and a prearranged
   out-of-band recovery path; do not change firewall rules on a production host.
5. Confirm the isolated leader cannot commit a new proposal. Confirm the
   remaining majority elects a replacement and commits a new proposal.
6. Restore the leader's peer paths. Confirm it steps down, catches up to the
   committed prefix, and reports the same term/log/commit state after convergence.
7. Repeat by stopping one follower during replication, then by isolating all
   peers (no quorum). No-quorum writes must fail rather than be reported committed.
8. Restart each process in turn using its original database and verify catch-up.
9. Repeat with measured delay and packet loss using Linux `tc netem` on the
   dedicated peer-facing interface. Record exact impairment settings and always
   remove the qdisc after the test.
10. Run the process-crash and SQLite integrity checks after each campaign. Keep
    physical power-loss validation separate; process termination is not power loss.

Firewall and traffic-control commands are deliberately not embedded in the node
runner. Apply faults through your lab's documented network controls so that the
operator can verify the exact affected interfaces and routes before changing
them. Record the before/after rules and cleanup confirmation.

## Evidence bundle

For every campaign, preserve:
- A unique experiment ID, UTC start/end time, operator, and exact git commit.
- Host identity, physical/virtual placement, hypervisor/failure-domain notes,
  OS/kernel, Python, OpenSSL, SQLite, filesystem, mount and storage details.
- Peer address map, certificate fingerprints, CA fingerprint and certificate
  validity windows (never private keys).
- Firewall/route/qdisc snapshots before, during and after each fault.
- Raw JSON stdout/stderr from all nodes and the exact proposal input/response.
- Per-node term, role, leader ID, last log index and commit index at each checkpoint.
- Restart records, SQLite `PRAGMA integrity_check` output, and database hashes
  after clean shutdown.
- A signed or checksummed manifest for the evidence archive.

Do not put private keys, CA private keys, passwords, or real customer data in the
evidence bundle.

## Acceptance matrix

| Scenario | Required observation | Result |
| --- | --- | --- |
| Healthy three-node cluster | One leader; proposal commits on a majority and propagates to all nodes | Pending |
| Leader isolated from both peers | Isolated leader cannot commit; connected pair elects and commits | Pending |
| Partition healed | Former leader steps down and converges to committed prefix | Pending |
| One follower stopped | Remaining two-node quorum can commit | Pending |
| No quorum | Proposals fail; no false commit acknowledgement | Pending |
| Process restart | Persisted state reloads and node catches up | Pending |
| Delay/loss campaign | Safety holds and convergence is recorded under stated impairment | Pending |
| Independent failure domains | Hosts do not share a single physical failure domain | Pending |
| Physical power loss | Separate hardware runbook passes on target storage | Not run |

A result is not "passed" because a process started or a workflow turned green.
Each row requires raw evidence and independent review. Record failures as well
as successes. If the runtime hangs, loses a committed entry, reports a minority
commit, or fails to converge, stop and preserve the failing evidence.

## Known runtime constraints

- The CLI is a research operator harness. It has no daemonization, privilege
  dropping, automatic restart policy, metrics endpoint, or remote admin API.
- A proposal command is an opaque Raft log entry. This harness does not apply
  OpenLink's checkpoint state machine on each host.
- The current runtime has fixed cluster membership and no joint-consensus
  reconfiguration, snapshot installation, log compaction, linearizable read
  protocol, or formal safety proof.
- The three-host experiment must be executed by an operator. GitHub Actions
  cannot establish independent physical failure domains or power-cut durability.
- Do not use this harness for production traffic or make production availability
  claims from the research campaign.

## Status

The runner and procedure are committed as an experiment harness. The three-host
campaign has **not** been executed by this repository change. All acceptance
matrix rows remain pending until evidence is collected from real hosts.
