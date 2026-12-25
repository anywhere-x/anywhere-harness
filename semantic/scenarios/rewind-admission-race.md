---
id: rewind-admission-race
title: Rewind verifies the run state and the valid lease under the lock
proves: [RW-02, RW-06, V-03]
edge: [地基：回退准入前已取得执行租约]
---

# Rewind verifies the run state and the valid lease under the lock

English | [中文](rewind-admission-race.zh.md)

## Given

The main agent already has one completed run, and the product is about to rewind to this run boundary. Another node may win the execution right before the rewind takes the session transaction lock.

## When

1. The interleaving of the two nodes is controlled so that the advancing node obtains a valid lease first.
2. Stop in each of the two windows — before the run start is written, and after it has been written — then let the rewind continue.
3. Compare the journal, context, timeline, agent state and execution right before and after the rejection.

## Then

- Both windows return `AGENT_BUSY`; the state and the database's valid lease are re-verified within the same session transaction lock (RW-02).
- The rejection appends no rewind row, draws no dead zone, rebuilds no view over the new one and deletes no one else's lease; SQLite and PostgreSQL behave the same (RW-06, V-03).
- With no run and no valid lease, the previously allowed rewind to row 0 remains available (RW-02).

## Glossary

- **Rewind admission**: verifying, before writing the rewind row, that the main agent is idle and holds no valid execution lease.
