# Federated domain policy foundation

## Purpose

This milestone adds a deterministic policy layer for routing between
independently administered domains. It is an in-process simulation feature;
it does not open sockets, relay live traffic, authenticate operators, or
provide cryptographic security.

## Model

- A `FederationDomain` has a unique domain identifier, operator label,
  enabled/disabled state, and maximum permitted message size.
- A `PeeringAgreement` represents bilateral administrative permission
  between exactly two domains. Both approval flags must be true, the
  agreement must be enabled, and the message must fit its size limit.
- A `FederationRegistry` is a validated immutable policy snapshot. Duplicate
  domain identifiers and duplicate domain-pair agreements are rejected.
- `select_federated_route` filters disallowed links on a copy of the supplied
  topology, then selects the deterministic minimum-latency route that remains.
  The caller's topology is never modified.
- `FederationDecision` records authorization, the selected route or denial
  reason, and the domain boundaries crossed. It contains no message payload.

## Security boundary

These approvals are simulation policy inputs, not signatures or proof of
operator identity. Domain and operator identifiers are labels. This feature
does not implement mutual TLS, public-key authentication, key management,
message encryption, integrity protection, replay protection, or revocation
distribution. Those controls require a separate design and reviewed
cryptographic implementations before any live deployment.

A reachable link is not automatically trusted. Cross-domain links without
an enabled, bilateral agreement are excluded from route calculation.
Unapproved shortest paths do not prevent selection of a longer, explicitly
permitted path.

## Reproducibility and limitations

Route selection uses the existing deterministic minimum-total-latency
algorithm. Message-size limits are expressed in bytes and are policy
constraints, not a throughput or wire-protocol model. No real networks are
discovered, contacted, or reconfigured.
