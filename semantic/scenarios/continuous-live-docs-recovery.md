---
id: continuous-live-docs-recovery
title: Lost document notifications are still caught up on a time boundary while live output keeps arriving
proves: [SV-03, MB-02, N-13]
edge: [服务接口：文档通知丢失但实时输出持续到达, 服务接口：提交后、推送前提交方节点崩溃, 服务接口：SSE 连接长时间没有事件]
---

# Lost document notifications are still caught up on a time boundary while live output keeps arriving

English | [中文](continuous-live-docs-recovery.zh.md)

## Given

The product has established an agent's event connection and received its first `live_snapshot`, which already carries the live preview in progress. The database has committed a new fact, but the commit's document notification is lost; live output keeps arriving on the same connection.

## When

1. The product keeps the connection, continuously receiving non-empty live output frames and no `update` for the committed fact.
2. The server checks the database version when its watermark deadline falls due, on a heartbeat interval independent of the output traffic.
3. Two consecutive checks both find the committed fact behind; the server catches up, and live output is read on afterwards.

## Then

- Without any notification, the committed fact whose document notification was lost is still delivered: after the two timed checks it arrives as an `update` with an `id`, whose `snapshot` carries the lost commit in `queued_inputs` (SV-03).
- The check does not grow with the number of live output frames — no check is made per frame, and delivering previews leaves the watermark deadline untouched — and every frame read pushes the heartbeat deadline by one whole interval (MB-02, N-13).
- The catch-up `update` arrives before the live frame queued behind it, the connection keeps the pipe position it had before the check, the `live` frames carry no cursor both before and after it, and the live frames queued behind the `update` are read in order afterwards (SV-03).

## Glossary

- Timed check: the watermark check, made when its monotonic deadline falls due (every fifteen seconds by default, SV-03), of whether the database is ahead of the connection's safe version number; a first finding only marks the connection behind once, and only a second consecutive finding catches up. Unaffected by live output frequency.
- Document notification: the hint that delivers a committed fact to the product as an `update` frame with an `id`; when the hint is lost, the timed check still finds the commit in the database.
