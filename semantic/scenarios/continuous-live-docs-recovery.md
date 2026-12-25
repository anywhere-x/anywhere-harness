---
id: continuous-live-docs-recovery
title: Lost document notifications are still caught up on a time boundary while live output keeps arriving
proves: [SV-03, MB-02, N-13]
edge: [服务接口：文档通知丢失但实时输出持续到达]
---

# Lost document notifications are still caught up on a time boundary while live output keeps arriving

English | [中文](continuous-live-docs-recovery.zh.md)

## Given

The product has established an agent's event connection; the database has committed a new fact, but the corresponding document notification is lost; live output keeps arriving.

## When

1. The product keeps the connection, continuously receiving non-empty live output batches and no document notification.
2. The server checks the database version on a heartbeat interval independent of the output traffic.
3. Two consecutive checks both find the written document behind; the server catches up, and live output is read on afterwards.
4. Compare the results when the database is not updated, the snapshot read fails, authorisation lapses and the client disconnects.

## Then

- Even without an empty batch, the persistent fact whose document notification was lost is still delivered after the two timed checks; the default interval is fifteen seconds.
- The check does not grow with the number of live output batches, and does not query the database on every batch.
- The catch-up carries the complete state and the live snapshot, keeping the original pipe position; live events not greater than the snapshot version are filtered, and later events continue to be read normally.
- A failed read sends only the closed error code and disconnects, leaking no component error content and sending no forged empty snapshot.
- Authorisation is re-verified as usual; after authorisation lapses or the client disconnects, reading stops and no longer occupies connection read resources.

## Glossary

- Timed check: checks by monotonic time whether the sent documents lag the database; unaffected by live output frequency.
- Document notification: a docs event telling the product that a committed document has been updated.
