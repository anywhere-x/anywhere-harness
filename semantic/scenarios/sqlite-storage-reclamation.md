---
id: sqlite-storage-reclamation
title: SQLite reclaims free pages in batches and waits for the current batch to exit
proves: [AR-16]
edge: [地基：SQLite 回收遇到活动事务、并发写入、失败或关闭]
---

English | [中文](sqlite-storage-reclamation.zh.md)

## Given

A newly created SQLite file store has more than 256 free pages after a batch of data is deleted. There are also existing stores using NONE and FULL modes respectively.

## When

1. The engine is made to run one background patrol.
2. Reclamation is requested within an open read transaction and within a write transaction containing a savepoint. In another case an independent connection holds a write transaction, and reclamation is attempted before it commits.
3. One batch of reclamation is made to fail, and the next round continues. A shutdown is requested when the next batch has already begun.
4. The existing NONE-mode and FULL-mode stores are opened separately.

## Then

- A patrol reclaims one batch, at most 256 pages. Committed messages and ordinary writes remain readable.
- When the current connection is inside a transaction, reclamation is rejected before the reclamation SQL executes. While an independent write transaction holds the lock, reclamation cannot complete; after the write transaction commits, reclamation can be done again.
- After a failure the patrol continues. Shutdown waits for the started batch to finish and then exits.
- The existing NONE store keeps its original mode, and the FULL store enables incremental reclamation. Existing data is still readable.

## Glossary

- **Free pages** are pages the database has released that still occupy file space.
