---
id: stream-control-recovery-boundaries
title: The boundaries of stream control and recovery
proves: [SV-03]
edge: [服务接口：连接恢复、消费确认或资源限制出现异常]
---

English | [中文](stream-control-recovery-boundaries.zh.md)

## Given

The product has already loaded a conversation, with committed documents and live progress kept separately in memory. Live progress writes no database, and execution and the observation connection are independent of each other.

## When

1. Establish respectively a first connection, a continued read from a valid position and a continued read from an invalid position, and let an active connection's retention window become invalid.
2. Make the pipe unavailable or the access right invalid, or create events and backlogs exceeding the allowed size; separately, make the client stop reading network data.
3. Receive two changes in the same network batch, successfully applying the first or failing during the first one's processing, then disconnect and reconnect.
4. Continuously trigger failure immediately after connection establishment, separately create a failure after a healthy connection; finally disconnect while the snapshot is not yet complete.

## Then

- Each connection establishment replaces the previous connection's preview with a complete live-preview snapshot. A normal continued read keeps the committed timeline and the loaded history pages, and delivers the missing commits from the same agent's confirmed cursor. On receiving `reset` reread that agent's first screen.
- A recoverable fault declares a backed-off reconnection; permission and protocol errors close explicitly, without retrying indefinitely. Redis being unavailable interrupts observation and may lose live content, without affecting committed facts; recovery does not promise to replay all intermediate changes.
- Only an `update` successfully applied and confirmed advances the cursor. A parse, forwarding or processing failure must keep the last confirmed position. Preview, reset and close frames carry no cursor.
- Standard line breaks, multi-line data and frames spanning chunks are parsed correctly; bad frames and over-limit frames cannot be skipped and then confirmed, and backlog and network-write waiting have explicit caps.
- Consecutive immediate failures use a bounded increasing backoff. The initial backoff is restored after a new commit is successfully applied or the connection reaches a healthy duration. After a disconnection mid-snapshot the complete preview must be obtained again, and an old connection's callback cannot overwrite the new subscription.

## Glossary

- consumption confirmation: after the consumer finishes processing this event, it explicitly allows continued reading by this event's id.
- observation cursor: the target agent's most recently confirmed commit observation position.
