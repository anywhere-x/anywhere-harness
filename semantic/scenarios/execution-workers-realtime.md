---
id: execution-workers-realtime
title: Multiple execution processes share a resumable live state and refuse old producers
proves: [EW-04, MB-08, SV-03, SV-13]
edge: [运行设施：本地多执行进程经同一连接观察实时状态]
---

English | [中文](execution-workers-realtime.zh.md)

## Given

The local deployment has no Redis; at least two execution processes advance different agents through the main process's in-memory live facilities; in the cloud the same story is executed with PostgreSQL and Redis. The product reads documents, the live snapshot and the event stream from the same HTTP entry.

## When

1. Have two execution processes at the same time produce model verbatim output, tool live output and committed document changes; the product observes the two agents separately.
2. Read repeatedly while a live write and a snapshot read meet; after disconnecting the product's event connection, reconnect with an old cursor, then cover separately the case where the cursor is still retained and the case where it has been trimmed away.
3. Have one agent change execution process by takeover and produce new progress, then let through an old producer's late write, replaced-entry cleanup and execution cleanup.
4. On an independent path make the live agent or Redis unavailable, then have the main process restart, and observe the client error and snapshot recovery.

## Then

- Any execution process's commits and live progress can be observed from the same HTTP entry of that deployment, missing nothing because memory is isolated per process; locally no Redis is needed throughout, and the cloud still uses the unified Redis live component.
- Updates of the live version, content and corresponding events keep the atomic boundary the port agrees on, and the snapshot never shows half an update; duplicate or reconnected events are handled idempotently by the original version. A valid cursor continues reading; an invalid cursor explicitly goes through document and live snapshot recovery, and cannot pass itself off as continuous.
- After a takeover the old producer's writes and cleanup are refused by the receiving end's current binding, and cannot overwrite new progress, delete the new execution's live or set the version back.
- A live fault is reported explicitly by the same port contract: live write failures are counted in isolation, and a failed reliable snapshot or event stream read cannot be forged as empty or as success; execution facts are still decided by the database. After the main process restarts and loses volatile state, the client recovers from the persistent documents and the current live, not treating an old cursor as a new stream position.

## Glossary

- live, event pipe: as in foundation MB-06, MB-08 and service interface spec SV-03, SV-13.
- Producer binding: the credential by which the receiver of live writes recognises the currently entitled producer; after a change of owner the old binding lapses.
