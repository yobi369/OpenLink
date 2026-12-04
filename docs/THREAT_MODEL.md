# Threat Model

## Status

This threat model describes an evolving research simulator and prototype
persistence layer. It is not a production network security certification.

## Assets and threats

Assets include message confidentiality/integrity, producer and domain identity,
federation policy, routing observations, availability, delivery metadata, and
experiment integrity. Threats include forged event schedules, replay, malicious
or compromised operators, false reachability, denial of service, storage
corruption, stale workers, and network partitions.

## Implemented controls in this branch

- Ed25519 signatures over canonical event schedules.
- Producer resource-scope authorization for every event target and peer.
- AES-256-GCM outbox payload protection with message/destination associated data.
- Explicit trusted public-key mapping and validity windows.
- Persistent monotonic event-producer sequence checks in SQLite.
- SHA-256 schedule identity bound to durable checkpoints.
- Optimistic checkpoint versions and transactional local delivery receipts.
- WAL/FULL SQLite profile and crash/reopen tests.
- Transactional outbox with stable idempotency keys and worker leases.

## Controls still required for production

- Cryptographically signed federation agreements and a complete operator identity/authorization lifecycle (event-target scopes are implemented as configured policy).
- Key provisioning, rotation, revocation, secure storage, and recovery.
- Mutual peer authentication and end-to-end message encryption/integrity.
- Networked consensus across independently hosted nodes, authenticated transport, membership management, and durable quorum operation.
- Receiver-side atomic idempotency for external effects.
- Filesystem/device-specific power-loss and restore validation.
- Rate limits, quotas, abuse controls, audit integrity, monitoring and incident response.

## Trust boundaries

A trusted signing key establishes schedule origin, not producer authorization.
A successful route means modeled reachability and policy eligibility, not
authenticated transport. A committed outbox record guarantees local handoff
intent, not completion of a remote side effect. A successful SQLite crash test
does not prove physical storage durability under all failure modes.

## Security design rule

AI recommendations must never bypass deterministic authorization or key policy.
