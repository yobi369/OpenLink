# Research Specification

## Working title

OpenLink: Resilience and Secure Message Delivery Across Federated Networks

## Problem statement

Communication paths across independently administered networks are vulnerable to link outages, node failures, intermittent connectivity, and changing trust or security policies. Existing protocols solve important parts of this problem, but OpenLink will investigate how a measurable orchestration layer can coordinate path selection, message delivery, and recovery across administrative boundaries.

## Primary research question

Can a federated communication engine preserve authenticated message delivery across independently operated network domains under changing connectivity, while keeping routing and security decisions inspectable and reproducible?

## Initial hypothesis

A deterministic, policy-constrained routing and delivery layer can improve message-delivery continuity under simulated link and node failures compared with a fixed-path baseline, provided that at least one valid path remains available.

This hypothesis is deliberately narrow. It does not claim that OpenLink can create connectivity where no physical path exists.

## Research questions

1. How quickly can the engine identify an unavailable path and select an alternate path?
2. What delivery success rate is achieved under defined failure patterns?
3. What control-plane overhead is introduced by route recomputation?
4. How do latency-aware route selection and simple shortest-hop routing compare?
5. How can independently administered domains exchange messages without assuming mutual trust?
6. How can cryptographic algorithms and keys be migrated without silently weakening security?

## Scope of the first milestone

The first milestone is a deterministic software simulator. It models nodes, administrative domains, links, link availability, routes, and message-delivery outcomes. Failure injection is performed only inside the simulator.

Out of scope for this milestone:
- Live network discovery or packet forwarding.
- Radio, Wi-Fi, cellular, fibre, or satellite transmission.
- Internet access without an upstream provider.
- Production identity, key management, or cryptographic negotiation.
- AI-driven routing or autonomous security actions.

## Baselines and evaluation

Initial baselines:
- Fixed route selected before failure.
- Recomputed minimum-total-latency route after a failure.

Measurements:
- Delivery success / failure.
- Selected path and estimated path latency.
- Route recomputation outcome.
- Recovery decision time within the simulator.
- Number of route computations.

Experiments must publish topology, parameters, random seeds (if randomness is introduced), software version, and results. A simulation result must never be presented as field validation.

## Novelty standard

Combining known protocols is not, by itself, a novel contribution. A defensible contribution must be demonstrated through a specific mechanism, measurable improvement, interoperability result, or reproducible evaluation against relevant baselines.

## Terminology

- **Node:** a simulated participant in the network.
- **Link:** a modeled connection between two nodes.
- **Domain:** an independently administered grouping of nodes.
- **Route:** an ordered sequence of nodes between a source and destination.
- **Federation:** cooperation between domains that retain separate administration.
- **Recovery:** selection of a valid alternate route after a modeled failure.
