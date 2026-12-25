---
id: redis-failure-isolation
title: Redis cache loss and network unresponsiveness stay isolated, and progress is cleaned up by run lifecycle
proves: [MB-02, MB-08, SV-13, DC-01]
edge: [服务接口：Redis 脚本缓存丢失但 live 文档仍在, 服务接口：Redis 接受连接后不再响应, 服务接口：活动执行长时间没有新输出, 服务接口：执行结束或被接手后旧事件仍能续读]
---


# Redis cache loss and network unresponsiveness stay isolated, and progress is cleaned up by run lifecycle

English | [中文](redis-failure-isolation.zh.md)

## Given

The cluster uses Redis to hold live documents and transport events; a model or tool is executing, possibly outputting continuously or possibly going a long time with no new output.

## When

1. Redis loses the script cache while the live document data is still there; after the engine receives an explicit script-not-exist error it writes progress again.
2. Redis accepts connections but no longer answers ordinary commands or blocking reads; live may be written while the model starts, outputs token by token, retries and finishes flushing, and during compaction and tool-source preparation. During the wait the run loop still has to renew, and a live operation not yet sent MUST NOT go on being sent after cancellation.
3. With Redis healthy, a blocking read with no new events waits for the duration the caller asked for.
4. The same live document has some entries, or all entries, with no new output; later a new connection reads the complete snapshot, then appending to the original entries continues.
5. When the run ends or is taken over, the remaining progress is explicitly cleaned up while the client still holds the event number it can continue from; the engine then produces a new set of progress.

## Then

- Script-not-exist is recognised by the error type Redis declares, the script is reloaded and the local cache updated; the next write succeeds, and document and events stay consistent.
- Ordinary Redis commands have a bounded read timeout, and a failure has no implicit multiple retries; a failed live write is only counted and does not block the model or tool from continuing. An async call moves the live operation to a background thread and waits once at a time, and ordinary calls of the same writer stay serial; when the network is unresponsive the event loop and the database renewal still advance. After cancellation only the single command already on the network may finish, and the rest of the batch is written no more. A pipeline read/write failure is returned as an unavailable error.
- A blocking read keeps the wait duration the caller asked for, adding only a bounded network margin; with no response the wait still ends.
- Entry metadata, bodies and arguments set no expiry by time; silence does not rely on reads and writes to keep surviving, a new connection still reads the complete document, and continuing to append loses no old content.
- An explicit cleanup does not reset the revision number that lives on together with the retained event pipe; the new progress's revision number is greater than the old one, and a client continuing from the old event number can still display it.

## Glossary

- Silence: the run has not ended yet, but there is temporarily no new progress output.
- Explicit cleanup: removing the remaining progress proactively at the run-end or takeover entry, not judging the end by how long there has been no output.
