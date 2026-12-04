# Threat Model

## Status

This is a threat model for an evolving simulator. It is not a claim that the current code implements production security controls.

## Assets

- Message confidentiality and integrity (future secure transport layer).
- Node and domain identity (future identity layer).
- Federation agreements and routing policy.
- Routing information and link-state observations.
- Message availability and delivery metadata.
- Experiment integrity and reproducibility.

## Adversaries and failure sources

- Accidental node or link failure.
- Intermittent or degraded connectivity.
- Malicious relay advertising false reachability.
- Spoofed node or domain identity.
- Forged or misrepresented federation approval.
- Replay, duplication, or tampering of messages.
- Downgrade attempts during future cryptographic negotiation.
- Denial of service through excessive route updates or message volume.

## Trust assumptions

- The simulator's topology and federation registry are supplied by the experiment author.
- Simulated node, domain, and operator identifiers are labels, not cryptographic identities.
- Bilateral approval flags represent policy state only; they are not signatures or proof of consent.
- A route indicates modeled reachability and policy eligibility only; it does not authenticate a peer.
- No production secrets or real user messages belong in simulator fixtures.

## Required future controls

- Mutual authentication between participating peers.
- Signed, versioned federation agreements with explicit expiry and revocation.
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

The simulator does not defend a live network, perform intrusion detection, or provide cryptographic confidentiality. Its tests validate modeled logic only.
