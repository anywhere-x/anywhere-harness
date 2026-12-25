---
id: device-endpoint-first-write
title: Requests waiting on the first write of a device stream
proves: [DE-05, DE-06]
edge: []
---

English | [中文](device-endpoint-first-write.zh.md)

## Given

The request has passed the connection-holding node's initial verification. In the control test, the transport stream can be made to wait at the first write, or to first receive one byte and then wait.

## When

1. The first request reaches the dispatch deadline while waiting for the first write.
2. The other two requests, while waiting for the first write, respectively encounter product revocation and replacement of the same Runtime's connection; the transport stream then becomes writable again.
3. The last request has already written one byte, and the remaining data cannot be written before the deadline.

## Then

- The expired and the revoked requests are both refused as `not_sent/not_executed`, and the device stream receives zero bytes.
- The partially written request is closed out as `sent/unknown`, the unfinished channel is closed, and nothing is continued or replayed.

## Glossary

| Term | Meaning |
|---|---|
| first write | The transport stream's first acceptance of this request frame's bytes. |
| connection generation | The random id of the current connection. A new id is generated when the same Runtime reconnects. |
