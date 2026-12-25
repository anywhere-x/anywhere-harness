---
id: execution-workers-startup-barrier
title: When the old leases exceed one page, the local process completes the revocation first and then opens scheduling
proves: [EW-03, L-11, N-12, S-07]
edge: [运行设施：单机旧租约超过一页且屏障未完成]
---

English | [中文](execution-workers-startup-barrier.zh.md)

## Given

A local SQLite `single` deployment has crashed, leaving more than two pages of valid old leases, unfinished runs, and approval and input waits that have not been answered. The new process obtains the local exclusive deployment guard and the node lock, and explicitly authorises `local_exclusive_reclaim`. A `cluster` control deployment with PostgreSQL and Redis is also prepared, declaring `expired_only`.

## When

1. Start the new local process and pause recovery before the revocation has covered the tail page. Read the readiness state and send a new task over HTTP.
2. Let recovery through, and compare the order of the complete revocation of the old set with ordinary scheduling. Observe the takeover tasks that have started advancing.
3. In separate deployments, make recovery error out and begin draining respectively, and wait for the in-flight storage calls to return.
4. Start the cluster control deployment. Compare the takeover behaviour before and after the database confirms the old leases have expired.

## Then

- HTTP listens first and persists input. While the barrier is closed there is no ordinary patrol, claiming or advancing, and the readiness check reports not ready.
- After the complete revocation, scheduling tasks claim and take over by the ordinary rules. The old set covers the tail page, and the leases newly obtained by the current node stay valid.
- Models, tools and whole rounds of advancing can continue once ready. Unreleased waits keep their state, and the takeover continues the original run. A recovery failure and draining both close the ordinary work entries and wait for the in-flight calls to actually exit.
- The cluster adjudicates natural expiry by the database clock, and joins the ordinary takeover only when there is no valid lease.

## Glossary

- Startup recovery barrier: the ordering boundary between the early local revocation of old leases and ordinary claiming.
- Tail page: the last batch when the old leases are scanned in primary-key order.
