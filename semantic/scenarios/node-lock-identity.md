---
id: node-lock-identity
title: Node id and deployment lock - local exclusive recovery, ordinary cluster patrol, a same-id process refused startup
proves: [N-11, N-12, L-11, N-10, P-01, P-02]
edge: [运行设施：同一节点编号起第二个进程, 运行设施：拿锁前旧进程还活着, 运行设施：同一数据目录、不同 node_id 的两个进程, 运行设施：集群节点重启且复用相同 node_id, 运行设施：本地重开时有别的节点正在推进, 运行设施：收回时租约已过期, 运行设施：推进者崩溃后同一节点编号重启, 运行设施：推进者崩溃后**别的**节点编号重启/接手]
---

# Node id and deployment lock - local exclusive recovery, ordinary cluster patrol, a same-id process refused startup

English | [中文](node-lock-identity.zh.md)

## Given

Node `n-1` of local SQLite `single` is killed while advancing the main agent `m`, and the data directory is still there. The new main process obtains the fixed exclusive deployment guard and the node lock, then explicitly authorises `local_exclusive_reclaim`. A PostgreSQL + Redis `cluster` is also prepared, declaring `expired_only`, to verify valid leases and expiry competition. The same node id is injected explicitly by trusted tests only; a real process generates a new id at every startup.

## When

1. Restart local SQLite `single` after the crash, obtain the local exclusive deployment guard and the node lock, and authorise local exclusive recovery. After the old leases are completely reclaimed in the background, continue per S-07.
2. Check readiness and health while a model or tool of the recovery is not yet finished. Check the leases newly produced after recovery, and the unreleased approval or input waits.
3. After a PostgreSQL `cluster` node restarts, it patrols in the background at once. The trusted test also simulates reusing the old holder id and checks the unexpired leases.
4. Two PostgreSQL `cluster` nodes contend for an expired lease at the same time through the canonical schema of the same database. The working directory and node id may differ.
5. With SQLite `single` already on the same database, try to open another `single` with a different id. Explicitly reuse the local node id by trusted test and try to obtain the same-id node lock. Also declare a real `cluster` startup with SQLite.
6. When the background takeover cannot dispatch or fails to advance, observe the release by credential and the fallback by ordinary patrol.

## Then

- Only explicit local-exclusive authorisation immediately revokes the complete old set, unaffected by the old holder id or by the single-page cap of 100. Leases newly created during recovery and unreleased waits keep their state.
- Readiness can be reported once the startup recovery barrier and the first patrol round complete. Models, tools and advancing tasks can keep executing.
- `cluster` competes for unleased or expired work only through the database, and holds no deployment guard or node file lock. Even when a trusted test reuses the old holder's id, valid leases stay as they are. When contending for an expired lease, only one holder succeeds, and the takeover produces no second `run.started`.
- A second SQLite `single` on the same database is refused by the fixed deployment guard. A same-id node is refused by the node lock, and a SQLite `cluster` is refused at real startup configuration validation. The deployment guard is held until admitted HTTP handler threads and every execution process have actually exited.
- A failed takeover releases only its own credential, falls back on ordinary patrol, and continues the original run.

## Glossary

- **Startup reclaim**: after local exclusive recovery is explicitly authorised, the complete revocation of the old lease set at startup.
- **File lock**: the fixed deployment lock of local SQLite and each node lock.
- **Recovery policy, deployment guard**: as in the runtime facilities spec.
