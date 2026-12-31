---
id: event-pipe-cursor-recovery
title: A cursor that cannot continue reading, or is truncated while being read, triggers snapshot recovery
proves: [N-13, MB-08, SV-03]
edge: [服务接口：模型逐字输出很多，断线期间管道已截掉旧事件]
---

# A cursor that cannot continue reading, or is truncated while being read, triggers snapshot recovery

English | [中文](event-pipe-cursor-recovery.zh.md)

## Given

The product records its position in the event pipe and then disconnects. Use the in-process memory pipe and the Redis pipe separately; the pipe is bounded, and old events may be truncated away.

## When

1. Pass in, separately, an unrecognisable format, a position that was never produced, a position from another stream, and an old position recorded before the pipe was cleared.
2. Take the starting position from an empty stream, read and append across nodes; taking the tail position repeatedly changes no existing event. Then have the starting position truncated, delete the stream and rebuild it, and reuse an old record id while rebuilding.
3. In another read, first confirm that the old position can still continue; keep appending events before the events are actually fetched, or during a blocking wait, so that the unread span is truncated away; also check the case where the stream is deleted during the wait and the wait times out.
4. Hand the read result to the event-stream entry; check zero wait, an ordinary blocking timeout and a wake by append separately.

## Then

- An unrecognisable, never-produced or already-invalidated position returns "cannot continue reading", and the entry re-sends the whole snapshot; an invalidated position MUST NOT be treated as the infrastructure being unavailable.
- The starting position of an empty stream is likewise subject to the retention range and the lifecycle; neither deleting and rebuilding nor reusing an old record id can make an old position valid again; internal records of the starting point do not appear in the live events or the recent-event list.
- When truncation happens during the read or during the blocking wait, it MUST NOT declare the read continued successfully after skipping the events in between; after a wait times out, it likewise confirms again that the position is still valid.
- Zero wait returns at once, an ordinary blocking timeout stays continuous, and a legitimate append wakes it in time; both the ordinary connection and the blocking connection have a bounded network waiting deadline.
- Memory and Redis obey the same recovery contract; the client does not need to recognise the backend, parse the position or guess at a data gap.

## Glossary

- Cursor: the position produced by the pipe that specifies where to continue reading next time.
- Truncation: a bounded pipe removing its oldest events to make room for new ones.
