---
id: deployment-mode-guard
title: PostgreSQL cluster admission on one database, the canonical schema, and takeover when the holder crashes
proves: [CF-13, L-01, L-04, L-11, N-12, S-07, SK-13]
edge: [运行设施：同一 PostgreSQL 数据库和规范 schema 启动多个真实 cluster 副本, 运行设施：PostgreSQL schema 省略、空字符串或连接默认值不同, 运行设施：集群旧持有者崩溃时执行租约仍有效]
---

English | [中文](deployment-mode-guard.zh.md)

## Given

An isolated PostgreSQL database and Redis are available. Each `cluster` main process has a complete readiness configuration and uses a connection role with the necessary permissions. The role and the DSN options may set a default `search_path` pointing at another schema. The startup configuration may use different working directories, DSN spellings and roles to access the same database.

For the crash check, an unfinished run of an agent holds a valid lease. Observe, by explicit execution and exit gates, the period when the old holder has not completed the hand-over and then crashes; whether the lease has expired is adjudicated by the database time.

## When

1. Start two real `cluster` processes, one omitting the schema and one giving an empty string, using different working directories, DSN spellings and role defaults. Check each one's `/readyz`, commit a business request through one replica, and read the persistent result from the other replica.
2. Start two more `cluster` processes with explicitly different schemas, letting the default `search_path` of the connection role or of the DSN options point at another schema. Submit business input to and read from each separately, and check each one's persistent result and `/readyz`.
3. While the old replica is down and the old holder has not yet completed its exit hand-over, start a new replica on the same database and canonical schema, and request the advancing of the same agent within the validity of the old lease.
4. The old holder crashes without actively releasing the lease. Before the database confirms the lease has expired, check the old lease and the run state; after it expires, observe the new replica taking over through ordinary patrol.
5. After the new execution right takes effect, let a late commit carrying the old credential and a cleanup arrive, then read the final run and tool-call results.

## Then

- Two real `cluster` processes on the same database and canonical schema serve at the same time, `/readyz` is 200 for both, and `checks.mode_guard` is `null`. Between the deployments there is no shared or exclusive deployment guard, and no dedicated connection for observing such a lock either. Both replicas read and write the same storage domain.
- An omission and an empty string both use `public`. The role default and the DSN options change the schema of neither the business writes nor the readiness probe. Explicitly different schemas each become ready and keep their business facts isolated.
- A new replica can become ready independently. Neither the old replica going down nor the old holder crashing rewrites a lease that is still valid; there are never two advancers, no early release, and no forged user-stop or business-failure ending.
- Only after the lease expires may the takeover be contested. The new advancer re-reads the persistent state and continues the original run, keeping the existing wait and tool-completion facts. The original run does not start again, and a call whose result is unknown does not re-send its external side effect.
- A late commit under the old credential is refused, the old cleanup MUST NOT delete the new lease, and in the end the ending is written only once.

## Glossary

- **Canonical schema**: as in the "Nodes and the clock" chapter of runtime facilities. The PostgreSQL business Store and the readiness probe use the same configuration-selected schema.
- **Exit gate**: an explicit synchronisation condition confirming whether the old executor has already exited.
