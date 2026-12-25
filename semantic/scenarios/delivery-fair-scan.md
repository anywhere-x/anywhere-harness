---
id: delivery-fair-scan
title: Failing deliveries and continuous new traffic do not starve healthy deliveries
proves: [O-05, O-06, O-09, P-02]
---

English | [中文](delivery-fair-scan.zh.md)

## Given

In one session a predecessor delivery keeps failing, and more than one batch of same-group deliveries follow it; another group has a healthy delivery. Other deliveries are claimed by other nodes, and new deliveries keep arriving while the claims hold.

## When

1. The delivery executor processes the backlog in batches; after the predecessor fails it keeps the order within the group and continues scanning.
2. A claim expires while new healthy deliveries keep being added.
3. Two nodes process pending deliveries at the same time.

## Then

- The healthy group is delivered within a bounded number of batches, and the successors of the failing group cannot overtake their predecessor.
- New deliveries do not extend one scan indefinitely, and an old delivery whose claim has expired gets another chance.
- Candidates go earliest-expiry-first; a valid claim and a message not yet due do not enter the candidates.
- Several healthy deliveries of the same group can still take effect in the same batch in production order, and multiple nodes do not make it take effect twice.

## Glossary

- **Group**: the sequence of deliveries with the same session, source agent and target agent.
- **Scan round**: after a fixed database time and a recorded upper bound, candidates are visited in batches, and the next round starts at the end.
