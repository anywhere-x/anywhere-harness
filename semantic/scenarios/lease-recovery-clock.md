---
id: lease-recovery-clock
title: The execution right stops in time after clock skew and a bus reconnect
proves: [L-03, L-09, L-10, N-04]
---

English | [中文](lease-recovery-clock.zh.md)

## Given

One node holds an agent's execution right. The node's wall clock disagrees with the database; the message bus may disconnect, and a stop hint may be lost.

## When

1. Before the first renewal the database is temporarily unavailable, and the time elapsed locally enters the early-abandon margin.
2. Another renewal gets no answer from the database at all.
3. Another node reclaims the execution right, and the old node then restores its bus subscription.

## Then

- The remaining duration declared by the database and the time elapsed locally decide the conservative stop deadline; the node's wall clock extends no execution right.
- Waiting for the database does not block the execution event loop; on reaching the safety margin, execution is cancelled.
- After the subscription is restored the lease is queried at once, and the old credential stops execution even before the next renewal is due.
- A node that lost the right deletes no new holder's lease and appends no wind-down journal rows.

## Glossary

- **Monotonic time**: records elapsed duration only, unaffected by wall-clock adjustment.
- **Execution right**: only by holding a valid lease can one commit an agent's facts inside a run.
