# Packet resilience benchmark baseline — 2026-12-03

## Execution record

- Package version: `0.8.0`
- Benchmark commit: `34e9da679dc19c0e4dd94135f07dac48f5e411c5`
- Runtime: Python 3.12.16 on GitHub Actions
- Workflow run: [47046673316](https://github.com/yobi369/OpenLink/actions/runs/47046673316)
- Archived artifact: `openlink-packet-resilience-34e9da679dc19c0e4dd94135f07dac48f5e411c5`
- Artifact ID: `15691135630`
- SHA-256: `e738ed612fae074a70c66bccc1730abc0c91a32bbaec11fdb0d1d4149e7dc9ea`
- Artifact retention: 90 days from the workflow run

## Matrix

The run contains 9 configurations: three synthetic topology families (ring, hub-and-spoke, random tree) crossed with 12, 24, and 36 nodes. Each configuration uses the same ten unique seeds (20261203–20261212), 10 concurrent messages per trial, 1,500-byte nominal payloads, a 600-byte MTU, three scheduled link events, and a 140-step simulation horizon.

This is 90 paired trials and 180 strategy executions. Each adaptive/fixed pair uses the same generated topology, message workload, event schedule, packet configuration, and seed.

## Observed baseline

| Topology | Nodes | Adaptive delivery | Fixed delivery | Adaptive-only recovered messages |
|---|---:|---:|---:|---:|
| Ring | 12 | 100% | 100% | 0 |
| Ring | 24 | 100% | 100% | 0 |
| Ring | 36 | 100% | 100% | 0 |
| Hub-and-spoke | 12 | 100% | 100% | 0 |
| Hub-and-spoke | 24 | 100% | 100% | 0 |
| Hub-and-spoke | 36 | 100% | 100% | 0 |
| Random tree | 12 | 100% | 100% | 0 |
| Random tree | 24 | 100% | 100% | 0 |
| Random tree | 36 | 100% | 100% | 0 |

Mean adaptive-minus-fixed delivery-rate advantage was zero across all nine configurations. Mean peak queue depth was 30.9 in each configuration. Retransmission bytes were zero except for the adaptive strategy in the 36-node random-tree configuration, which averaged 324.6 bytes; fixed-route retransmission bytes were zero.

## Interpretation and next experiment

This baseline demonstrates that the benchmark runner is reproducible and that both strategies complete the selected workloads under this event schedule. It does **not** demonstrate an adaptive-routing delivery advantage. The generated outage events did not consistently disrupt the initially selected route carrying the workload, and the simulation horizon was sufficient for fixed-route traffic to complete after transient interruptions.

The next experiment should deliberately select a link on the active source-to-destination route whose removal leaves an alternate path, hold that link unavailable long enough to expose route adaptation, and report delivery-step and recovery-step distributions in addition to delivery rate. That should be treated as a new stress profile, not retroactively substituted for this baseline.

The full JSON artifact preserves every seed-level run, per-message outcome, queue-depth trace, retransmission count, delivery step, and recovery observation. The artifact is the authoritative raw record for this execution.

## Limitations

These are synthetic discrete-time model results, not measurements from deployed networks. The sample is a controlled benchmark matrix, not a representative statistical sample of Internet or radio conditions. Do not interpret this table as proof of production routing performance.
