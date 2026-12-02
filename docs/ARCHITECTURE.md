# Architecture

## Design boundary

The first release is an in-process simulator. It does not open sockets, inspect host interfaces, transmit radio signals, or modify operating-system network configuration.

## Logical layers

1. **Topology model** — nodes, administrative domains, and links.
2. **Routing engine** — deterministic route computation over available links.
3. **Message simulation** — evaluates whether a message can traverse a computed route.
4. **Experiment harness** — applies controlled failures and records outcomes.
5. **Future federation/security layer** — domain policies, peer authentication, and secure relay protocols; not implemented in the initial milestone.

## Initial package layout

- `openlink.models`: immutable node, link, route, message, and delivery record types.
- `openlink.topology`: topology validation, link state, and shortest-latency route calculation.
- `openlink.simulator`: message-delivery simulation over the current topology.

## Routing semantics

The initial routing objective is minimum sum of configured link latency among currently available links. It is a simulation metric, not a measured end-to-end latency. Ties are resolved deterministically using lexicographic path ordering.

Unavailable links are excluded. A missing route raises `NoRouteError`. The routing engine does not infer trust from reachability; trust policy is a separate future concern.

## Error handling and invariants

- Node identifiers are unique.
- Links connect two distinct nodes already present in the topology.
- Link latency and bandwidth must be positive.
- Link state changes affect subsequent route calculations.
- Routes contain the requested source and destination.
- No route is returned if no available path exists.

## Future extension points

- Routing strategies behind a common interface.
- Store-and-forward queues with expiry and duplicate suppression.
- Domain-level policy and authenticated federation.
- Link metrics such as loss, capacity, jitter, and administrative cost.
- Cryptographic provider abstraction backed by reviewed implementations.
- Experiment exporters for JSON/CSV and benchmark comparisons.

Extensions must preserve deterministic tests and explicit trust boundaries.
