---
id: store-read-only-snapshot
title: On both databases, writes into a read-only snapshot are refused by the component
proves: [N-08, N-09, N-13, V-20]
edge: [运行设施：只读快照范围内误发写入]
---

# On both databases, writes into a read-only snapshot are refused by the component

English | [中文](store-read-only-snapshot.zh.md)

## Given

An observer needs to read several states within the same read-only snapshot. The snapshot body may call a write entry by mistake; the storage component is responsible for refusing the write with the database's native capability.

## When

1. Inside a read-only snapshot on SQLite and on PostgreSQL separately, try to write facts and inbox rows, and nest another read-only snapshot and an ordinary transaction.
2. Inside an existing write transaction, try to enter a read-only snapshot, then continue the original write transaction.
3. After the read-only snapshot exits, initiate a normal write again, and check the notifications and the persistent facts.

## Then

- Both the top-level and the nested read-only snapshot refuse writes; an ordinary transaction nested inside a read-only snapshot cannot lift the read-only guarantee.
- Entering a read-only snapshot inside an existing write transaction is explicitly refused at entry, without executing the snapshot body and without damaging the outer write transaction.
- A refused write produces no fact or notification, keeps the database's original failure type and is not retried as busy; after the exit, normal writes are available again.
- The two databases follow the same behaviour contract; the caller recognises neither backend, and adds no read-only protection of its own.

## Glossary

- Read-only snapshot: several states read in one read come from the same consistent version, and the database natively refuses writes inside the snapshot.
- Refusal at entry: an explicit error is returned before the snapshot body executes, and the outer transaction can continue.
