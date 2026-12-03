# Traffic Workload and Packet Failure Simulation

## Existing message workload

The original `run_traffic_workload` model provides deterministic bounded FIFO
queues, shared bidirectional link byte budgets, incremental message
serialization, partial-hop carry-over, retries when capacity or routes are
unavailable, and a finite simulation horizon. It remains useful for queue
experiments and backwards-compatible tests.

## Packet-level extension

The `openlink.dynamic` module adds a separate MTU-aware packet simulation:

- A message payload is split into fragments no larger than
  `mtu_bytes - header_bytes`. Each fragment carries a packet index and is
  reassembled only after all fragments reach the destination.
- Each packet is serialized over a shared per-link byte budget. The model
  accounts for configurable per-packet header bytes on every hop.
- Link events are applied before their one-based simulation tick. An event may
  change availability, bandwidth, or packet loss probability. Events are
  sorted deterministically; later values replace earlier state for that link.
- If a link fails during serialization, the packet's byte offset and pinned
  next hop are retained. The packet pauses and resumes on that same hop after
  recovery; already serialized bytes are not silently discarded.
- Packet loss is sampled after a complete packet transmission using a stable
  seed derived from the run seed, tick, packet identity, attempt, and hop.
  Retries wait for the configured timeout and are bounded by `max_retries`.
- Adaptive routing recomputes a shortest-latency route when selecting each
  new hop. The fixed strategy follows the route selected from the initial
  topology and waits if that route becomes unavailable.
- Both strategies receive the same messages, event schedule, configuration,
  and deterministic loss seed through `run_strategy_comparison`.

## Metrics

Per-message results include terminal status, delivered packet count, packet
count, delivery step, retransmission count, serialized bytes, queue-wait
steps, and recovery steps (from first observed blocking to first resumed
forward progress). The aggregate report includes delivery/rejection/expiry
counts, peak queue depth, total queue depth by tick, transmitted bytes,
retransmission bytes, and applied link-event count.

Recovery steps are simulator ticks, not seconds or measured Internet recovery
latency. Retransmission bytes count bytes serialized on retry attempts.
Queue depth is the total number of queued packets across nodes at the end of
each executed tick.

## Model boundaries

This is MTU-aware packetization and reassembly inside a deterministic
simulation, not a complete IP implementation or a packet-capture emulator.
It does not implement IPv4/IPv6 header fields and fragmentation rules,
fragment overlap attacks, ICMP/PMTUD, TCP/QUIC acknowledgement and congestion
control, propagation delay, jitter, reordering, half-duplex radio scheduling,
cryptographic processing, or live device behaviour. Packet loss is an
abstract per-hop probability, not a calibrated physical channel model.
Queue service order and per-tick iteration are deterministic and can affect
contention. Real-world claims require a separately validated protocol model
and controlled field measurements.
