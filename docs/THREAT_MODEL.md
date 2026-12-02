# Threat Model

## Status

Initial simulator threat model. This document is not a claim that the current code implements production security controls.

## Assets

- Message confidentiality and integrity (future secure transport layer).
- Node and domain identity (future identity layer).
- Routing information and link-state observations.
- Message availability and delivery metadata.
- Experiment integrity and reproducibility.

## Adversaries and failure sources

- Accidental node or link failure.
- Intermittent or degraded connectivity.
- Malicious relay advertising false reachability.
- Spoofed node or domain identity.
- Replay, duplication, or tampering of messages.
- Downgrade attempts during future cryptographic negotiation.
- Denial of service through excessive route updates or message volume.

## Trust assumptions

- The initial simulator's topology is supplied by the experiment author.
- Simulated node identifiers are labels, not cryptographic identities.
- A route indicates modeled reachability only; it does not indicate authorization or trust.
- No production secrets or real user messages belong in simulator fixtures.

## Required future controls

- Mutual authentication between participating peers.
- End-to-end message authentication and encryption.
- Explicit domain admission and authorization policies.
- Replay protection, message identifiers, expiry, and bounded queues.
- Rate limits and resource quotas.
- Secure key storage, rotation, revocation, and recovery.
- Authenticated algorithm negotiation with downgrade resistance.
- Audit logs that avoid exposing message contents or secrets.

## Security design rule

AI-generated recommendations must never bypass deterministic security policy. Cryptographic algorithm selection, peer authorization, and key acceptance require explicit policy checks and auditable outcomes.

## Out of scope

The first milestone does not defend a live network, perform intrusion detection, or provide cryptographic confidentiality. Its tests validate simulation logic only.
