---
id: storage-reclamation
title: Storage reclamation runs in batches and does not change session facts
proves: [AR-16, AR-17]
edge: [地基：SQLite 回收遇到活动事务、并发写入、失败或关闭, 地基：PostgreSQL 创建大文本列或触发存储回收]
---

English | [中文](storage-reclamation.zh.md)

## Given

SQLite uses a newly created isolated file store with free pages left by deleted content; there is also a real PostgreSQL test service, with each case using an independent namespace. Session facts and view versions can both be checked.

## When

1. A newly created SQLite store and already-created isolated NONE-mode and FULL-mode stores are opened separately, checking the mode and the original content; a batch of temporary content is deleted, then the engine is started for a real background patrol, continuing the patrol after the due archive cleanup.
2. Reclamation is attempted within a native connection transaction, a nested write transaction and a read-only transaction; ordinary writes are submitted from another thread and an independent connection, and from a connection held by an independent execution process, interleaving with reclamation.
3. One batch of reclamation is made to fail and the subsequent patrols are observed, checking the cumulative diagnostics of same-round object failures and reclamation failures; another batch is paused, and the engine is closed to release this batch.
4. PostgreSQL creates the current tables in an independent namespace, and the storage reclamation port is called.

## Then

- A new SQLite store enables incremental reclamation; an already-created NONE store stays NONE, a FULL store natively switches to incremental reclamation, and the original content is unchanged. With incremental reclamation enabled, at most 256 free pages are removed each time, subsequent patrols keep reclaiming, and the free pages and file page count decrease.
- An attempt inside a transaction is rejected before the reclamation SQL executes; concurrent transactions are serialised by the connection lock and the database's native lock, reclamation occupies only one batch, and ordinary writes are neither lost nor duplicated.
- Reclamation alone changes no journal, message, view content or version number; normally committed facts and version advancement keep their original semantics.
- A failed batch leaves a diagnostic, and subsequent rounds continue; closing waits for the current batch to exit, after which no new batch is started.
- The specified large-text columns of PostgreSQL include the context message column, and their compression declarations are all LZ4; the gzip archive byte-string column has no extra compression declaration. The reclamation port issues no SQL, triggers no table creation or connection, and changes no facts.

## Glossary

- Free page: a page in the database that has been released, is available for reuse but may still occupy file space.
- Incremental reclamation: processing only a fixed number of free pages each time, releasing the connection lock on completion.
- LZ4: a column compression algorithm supported by the PostgreSQL server build.
