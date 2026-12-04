# Federated message relay simulation

## Purpose
The relay layer demonstrates end-to-end forwarding through independently
administered domains under the policy model in [FEDERATION_POLICY.md](FEDERATION_POLICY.md).
It is a synchronous, in-process simulation and does not send packets over real interfaces
or persist relay state between calls.

## Message envelope
`FederatedMessage` carries a message ID, source and destination node IDs, opaque
bytes payload, creation step, and exclusive expiry step. Expiry uses discrete
simulation steps, not seconds.

## Forwarding and audit trace
`relay_federated_message` selects a route using federation policy, then checks
each hop against link availability, domain status, message-size limits, and
bilateral peering approval. Each hop consumes one simulation step.
`RelayHopTrace` records step, endpoint nodes/domains, boundary crossing,
authorization outcome, and a payload-free reason. The topology is not mutated.
A denied or expired message receives no delivery receipt.

## Duplicate suppression and receipts
Callers provide an immutable set of previously delivered message IDs.
Duplicates are rejected before routing. Only successful delivery adds the ID
to the returned set. `DeliveryReceipt` records message ID, source/destination
domains, simulated delivery step, and route. It is not signed or cryptographic.

## Limitations and next research
This version models one synchronous relay attempt over a stable topology and
policy snapshot. It does not model durable partial relay state, concurrent
updates, peering withdrawal mid-hop, intermediate node crashes after acceptance,
message authentication/encryption, or real transport protocols. Next experiments
should introduce controlled peering withdrawal, intermediate-domain outages,
persistent hop state, and adversarial duplicate/retry schedules.
