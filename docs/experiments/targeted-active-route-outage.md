# Targeted active-route outage experiment

## Research question

When an edge on the initially selected shortest-latency route becomes unavailable, can the adaptive strategy deliver messages over a still-valid alternate route sooner than the fixed-route baseline?

## Design

- Generate paired deterministic synthetic topologies using the existing ring, hub-and-spoke, and random-tree generators.
- Compute the initial source-to-destination route.
- Consider only edges on that route; select an edge only when removing it leaves a distinct source-to-destination route. Seeds without such an edge are recorded as skipped, never counted as successful trials.
- Apply the same outage to both strategies before the first simulation tick and restore the edge at tick 25.
- Run four equal messages per trial with identical packetization, queue, timing, and seed inputs.
- Repeat 10 fixed seeds for each of nine topology/size configurations (90 attempted paired trials).

## Primary measurements

Delivery rate, per-message delivery step, adaptive-faster trial count, selected failed edge, initial and alternate routes, queue-depth traces, retransmission bytes, and complete per-message outcomes are retained in JSON.

## Interpretation rules

A result supports the simulator hypothesis only when adaptive delivery is earlier under the same outage and workload. A skipped seed is not a failure or success; it is an ineligible topology. Report eligible and skipped counts. Delivery-step differences are simulation ticks, not wall-clock convergence time.

## Limitations

This is a deterministic discrete-time graph/packet simulation. It does not establish live-network performance, Internet-scale routing behaviour, radio performance, protocol interoperability, or production readiness. The selected edge is guaranteed to be on the initial shortest path, and an alternate route is verified before the trial; this is a targeted stress profile, not a representative random-failure distribution.
