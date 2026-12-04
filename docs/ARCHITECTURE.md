# Architecture

## Design boundary

OpenLink remains an in-process simulator. It does not open sockets, inspect host interfaces, transmit radio signals, or modify operating-system network configuration.

## Logical layers

1. **Topology model** — nodes, administrative domains, and links.
2. **Federation policy** — registered operators, bilateral peering approvals, domain status, and message-size constraints.
3. **Routing engine** — deterministic route computation over links permitted by topology and federation policy.
4. **Message simulation** — bounded store-and-forward delivery and packet-level failure modeling.
5. **Experiment harness** — applies controlled failures and records reproducible outcomes.
6. **Future identity/security layer** — cryptographic peer authentication, signed policy exchange, and secure relay protocols; not implemented.

## Package layout

- `openlink.models`: immutable node, link, route, message, and delivery record types.
- `openlink.topology`: topology validation, link state, and shortest-latency route calculation.
- `openlink.federation`: domain registry, bilateral peering policy, and policy-constrained route selection.
- `openlink.traffic` and `openlink.dynamic`: bounded message and packet workload simulation.
- `openlink.*benchmark`: seeded experiment generation and machine-readable reports.

## Federation route selection

A `FederationRegistry` is an immutable policy snapshot containing unique domains and at most one agreement per unordered domain pair. Each cross-domain link is eligible only when the corresponding agreement is enabled and both participating domains have approved it. Domain enabled state and per-domain/per-agreement message-size limits are also enforced.

The federation selector filters disallowed links on a copy of the topology, then runs the existing deterministic minimum-total-latency algorithm. It therefore can select a longer authorized path instead of accepting a shorter unapproved path. The caller's topology is not mutated. A `FederationDecision` records the selected route or a denial reason and the domain boundaries crossed.

## Trust and security boundary

Operator identifiers and approval flags are simulation inputs, not authenticated identities or signed consent. The registry does not distribute keys, verify signatures, negotiate cryptographic algorithms, or encrypt messages. Reachability alone never grants cross-domain permission. Production federation requires a separately designed identity, key lifecycle, and secure transport layer with independent security review.

## Routing semantics

The routing objective is minimum sum of configured link latency among links currently available and allowed by policy. This is a simulation metric, not measured end-to-end latency. Ties are resolved deterministically using lexicographic path ordering.

## Invariants

- Node identifiers are unique.
- Links connect two distinct nodes already present in the topology.
- Link latency and bandwidth must be positive.
- Federation domain identifiers and domain-pair agreements are unique.
- Cross-domain links require enabled bilateral approval.
- Domain and agreement message-size limits are enforced before route selection.
- Policy filtering never mutates the caller's topology.
- A missing permitted route is denied rather than silently trusted.

Extensions must preserve deterministic tests and explicit trust boundaries.
