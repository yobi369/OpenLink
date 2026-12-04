# Roadmap

## Gate 1 — Research and simulator foundation (complete)

- [x] Establish project purpose, scope, research question, and threat model.
- [x] Implement deterministic topology and route computation.
- [x] Add message-delivery simulation and failure tests.
- [x] Establish CI and reproducible test instructions.

## Gate 2 — Resilience experiments (complete)

- [x] Add controlled link failure and recovery injection.
- [x] Compare fixed-path and recomputed-route baselines.
- [x] Add seeded benchmarks and machine-readable results.
- [x] Evaluate targeted active-route outages across synthetic topologies.

## Gate 3 — Federated domains (in progress)

- [x] Model independently administered domains and explicit bilateral peering.
- [x] Enforce domain status and message-size policy during route selection.
- [ ] Add multi-domain message relay and per-boundary decision traces.
- [ ] Evaluate federation under peering withdrawal and domain outages.
- [ ] Define authenticated operator identity and agreement lifecycle.

## Gate 4 — Secure messaging

- [ ] Define message envelope, identity, and key lifecycle.
- [ ] Integrate reviewed cryptographic libraries and standardized algorithms.
- [ ] Test authentication, replay protection, key rotation, and downgrade resistance.
- [ ] Perform an independent security review before any live deployment.

## Gate 5 — AI-assisted analysis

- [ ] Establish deterministic baselines first.
- [ ] Evaluate anomaly detection and link-failure prediction against held-out scenarios.
- [ ] Measure false positives, false negatives, overhead, and explainability.
- [ ] Keep enforcement and cryptographic policy deterministic.

## Gate 6 — Interoperability and field validation

- [ ] Specify protocol adapters and gateway boundaries.
- [ ] Test in an isolated lab with authorized equipment.
- [ ] Obtain regulatory and spectrum guidance before any radio experiments.
- [ ] Publish reproducible benchmarks and limitations.

No gate is complete based only on a UI demonstration or an unverified claim.
