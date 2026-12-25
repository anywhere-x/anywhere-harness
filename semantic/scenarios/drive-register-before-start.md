---
id: drive-register-before-start
title: Background advancing keeps registration, draining and takeover consistent
proves: [W-09]
---

# Background advancing keeps registration, draining and takeover consistent

English | [中文](drive-register-before-start.zh.md)

## Given

Delivery and patrol keep handling other agents' work. The current node already has an advance task, the database transaction has been issued, and the receipt is still being awaited.

## When

1. A commit is made to trigger a delivery while the observation read is kept waiting. It is checked whether delivery and wake can keep being delivered.
2. The advance task is told to drain when the database transaction starting execution has committed but the receipt has not yet been delivered, and the receipt is then delivered. In another case it drains while the terminal commit is blocked by the database, and the block is then released.
3. A pending delivery is triggered on the draining node. A successor advancer reads the retained facts and takes over the original run.

## Then

- A committed delivery takes effect as usual, the wake hint can be handed to the scheduler, and the observation read can still wait independently.
- Draining waits for the already-issued database operations to give a result. When the start of execution has been confirmed, the execution right is handed back by the original credential, and model or tool calls not yet issued are no longer dispatched. A committed terminal keeps its original result.
- The draining node retains pending deliveries, and a successor node can claim them. An unfinished run keeps the original id, and there is only one run start in the database.

## Glossary

- **Drain**: stop new dispatch and wait for accepted work to actually exit.
