# Roadmap

## Gate 1 — Research and simulator foundation (current)

- [x] Establish project purpose and scope.
- [x] Define research question and initial hypothesis.
- [x] Document architecture and initial threat model.
- [ ] Implement deterministic topology and route computation.
- [ ] Add message-delivery simulation and failure tests.
- [ ] Establish CI and reproducible test instructions.

**Exit criteria:** all tests pass; a deterministic example demonstrates route selection and alternate-route selection after a link failure; limitations are documented.

## Gate 2 — Resilience experiments

- Add controlled node and link failure injection.
- Compare fixed-path and recomputed-route baselines.
- Measure delivery rate, route latency, and recovery behaviour.
- Add repeatable experiment seeds and machine-readable results.

## Gate 3 — Federated domains

- Model independent administrative domains.
- Define explicit federation and admission policies.
- Test cross-domain relaying without assuming universal trust.
- Document abuse controls and operational boundaries.

## Gate 4 — Secure messaging

- Define message envelope, identity, and key lifecycle.
- Integrate reviewed cryptographic libraries and standardized algorithms.
- Test authentication, replay protection, key rotation, and downgrade resistance.
- Perform an independent security review before any live deployment.

## Gate 5 — AI-assisted analysis

- Establish deterministic baselines first.
- Evaluate anomaly detection and link-failure prediction against held-out scenarios.
- Measure false positives, false negatives, overhead, and explainability.
- Keep enforcement and cryptographic policy deterministic.

## Gate 6 — Interoperability and field validation

- Specify protocol adapters and gateway boundaries.
- Test in an isolated lab with authorized equipment.
- Obtain regulatory and spectrum guidance before any radio experiments.
- Publish reproducible benchmarks and limitations.

No gate is considered complete based only on a UI demonstration or an unverified claim.
