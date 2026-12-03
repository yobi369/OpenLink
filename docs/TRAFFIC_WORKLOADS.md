# Traffic Workload and Queue Simulation

## Purpose

This milestone extends route-availability experiments with a deterministic,
discrete-time store-and-forward workload. It models bounded per-node FIFO
queues, shared per-link byte budgets, incremental message serialization,
partial-hop carry-over, retries, and a finite simulation horizon.

## Model

- Messages enter their source queue in caller-supplied order.
- Each node has a fixed message-count queue capacity. Forwarding waits when
  the next node's queue is full.
- At each tick, each node processes only the entries present at tick start.
  A message can therefore complete at most one hop per tick.
- Link capacity is converted to a per-tick byte budget from decimal Mbps
  (1 Mbps = 1,000,000 bits/s) and the configured millisecond tick. The budget
  is shared across both directions of a link.
- Messages are serialized incrementally. A message larger than the available
  budget carries its byte offset into later ticks rather than failing an
  all-or-nothing size check. The report counts bytes serialized over links,
  so a multi-hop message contributes its payload size once per hop.
- Once the first byte of a hop is serialized, the next-hop neighbour is pinned
  until that hop completes. If the link becomes unavailable in a future
  time-varying extension, the in-flight hop should pause rather than silently
  reroute already serialized bytes.
- A message with no available route or insufficient capacity remains queued
  and is retried on later ticks. Queue admission and service order are
  deterministic.
- Messages still queued at the configured horizon expire. Their result
  preserves the count of bytes already serialized.

## Metrics

The report includes per-message terminal status, hop count, queue-wait steps,
delivery step, bytes serialized, total delivered/rejected/expired counts,
steps executed, peak observed queue depth, and aggregate link bytes serialized.
These are simulator counters, not wall-clock network measurements.

## Limitations and next experiments

This remains a controlled synthetic abstraction, not a packet-level network
simulator. It models message-level fragmentation/serialization, not IP packet
fragmentation, MTU, headers, retransmission of corrupted frames, propagation
delay, loss probabilities, half-duplex radio scheduling, protocol overhead,
cryptographic costs, or real device/network behaviour. Link availability is
static during a workload run; time-varying failure injection is future work.
The deterministic node iteration order can influence contention outcomes.
Future work should evaluate alternative schedulers and validate the
abstraction against a well-defined reference model before making performance
claims.
