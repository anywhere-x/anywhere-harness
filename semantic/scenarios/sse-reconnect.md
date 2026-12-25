---
id: sse-reconnect
title: Event-stream reconnect: continuing from the pipe, catching up by revision after truncation, heartbeat as the backstop for lost pushes, and Redis in the cluster
proves: [SV-03, MB-06, MB-08, V-20]
edge: [服务接口：客户端断线重连, 服务接口：SSE 客户端断开, 服务接口：模型逐字输出很多，断线期间管道已截掉旧事件, 服务接口：两个节点先后提交同一个代理，推送乱序到达, 服务接口：提交后、推送前提交方节点崩溃, 服务接口：集群里 Redis 断开, 服务接口：客户端读得太慢，连接积压超过上限, 服务接口：SSE 连接长时间没有事件]
---


# Event-stream reconnect: continuing from the pipe, catching up by revision after truncation, heartbeat as the backstop for lost pushes, and Redis in the cluster

English | [中文](sse-reconnect.zh.md)

## Given

The product observes an agent using a mock model through a real HTTP connection. In the cluster scenario, two engines share the database and Redis.

The main agent `m` of session `s-sse`. The product has read the history interface once to obtain `rev`, then opens the event stream
`POST /v1/stream` (the body carries `session_id`, `agent_id`, `rev`).

## When

1. The product sends a user message: the event stream first receives `live` fragments (`kind: text`), then `docs`. Every
   `docs` and `live` carries an SSE `id:`, written as `revision number-pipe position`.
2. The client reconnects with `Last-Event-ID`. After the kept position there are live and document batches arriving in order. One of the batches covers the connection's safe revision, and another has a revision gap before it.
3. The pipe capacity is very small, and the fragments during the disconnect have truncated that position away: reconnecting with `Last-Event-ID`, the server reads the database by the revision number in it and writes one `docs`: five snapshots in full, plus timeline entries with a greater revision number; afterwards it goes on writing from the pipe's tail. The fragments from during the disconnect cannot be made up.
4. The commit completed but the pipe append was lost, and no new document batch follows. Even with `live` arriving continuously, the connection still checks the database revision on an independent clock, and catches up after falling behind twice in a row.
5. Two engine instances share the database and Redis. One advances, and the other's connection receives `docs` and `live`. When the two commit the same agent one after the other and document batches arrive out of order, the connection delivers by continuous coverage or catches up.
6. Redis disconnects at the opening screen, at the first read of a continuation and at a read inside the connection respectively. The run still commits, and the connection writes `reconnect_required/stream_unavailable` and then disconnects. After Redis recovers, the client reconnects with `Last-Event-ID` and catches up.
7. The client reads too slowly and the backlog exceeds the limit. After receiving `reconnect_required/slow_consumer`, the client abandons that cursor and reconnects to the opening screen.
8. The SSE client disconnects (or the server's write fails): the server releases its reads from the pipe and leaks nothing (SV-03).

## Then

- One event format per kind: `id: <revision number-pipe position>` + `event: <event name>` + `data: <one line of JSON>`
  (SV-03).
- When the pipe can be continued, reading continues in order. When the current authorisation holds and the revisions are completely covered, the shared document increment is delivered directly. On a gap, SQL catch-up starts from the original safe revision. When the pipe position is lost, the opening screen makes it up. Snapshots and timeline entries both agree with the database (SV-03, MB-06).
- After a lost push, the independently timed revision check finds the lag and catches up (SV-03, V-20).
- In the cluster, events travel across nodes through the Redis pipe; a single machine uses the in-process memory pipe (MB-08).
- After the connection ends, all reads from the pipe are released (SV-03).
- Old live events already included in the opening-screen snapshot are not pushed again, but their pipe positions are still consumed; the next read starts from the new position,
  an empty read can send a heartbeat, live events with a newer revision number are pushed as usual, and there is no busy loop on the same old event (SV-03).

## Glossary

- **Event pipe**: one per agent, bounded, an event sequence read onwards by position; in-process memory on a single machine, a Redis stream in a cluster (MB-08).
- **Revision number**: one per agent, incremented in the transaction that changes its outward document; when a continuation fails it is made up by this (V-20).
- **Heartbeat backstop**: when the connection is idle, the database revision number is compared every 15 seconds, and a lost push is found by reading the database and catching up (SV-03).
