---
id: mysql-cluster-admission
title: MySQL cluster admission of two processes on one database, session idempotency and independent exit
proves: [CF-13, N-08, N-12, RQ-02, SK-01, SK-13]
edge: [运行设施：同一 MySQL 数据库启动多个真实 cluster 副本, 运行设施：真实进程以服务器数据库声明 single]
---

English | [中文](mysql-cluster-admission.zh.md)

## Given

An isolated MySQL 8 database and Redis are available. Two deployment configurations point at the same database and Redis, declare `cluster` and their own listening addresses, and satisfy the cluster readiness configuration. One authorised product can send requests to both entries, and the test model can receive the real HTTP calls made by the execution processes.

## When

1. Start two real MySQL + Redis main processes separately from the CLI, and request `/readyz` through each one's HTTP address.
2. The same product sends `POST /sessions/create` to both main processes concurrently, with the same request id and content both times. Use the session id from the responses to call `/sessions/status/read` on both entries, then check the creation fact in the shared database.
3. Submit one independent create request through each of the two main processes, then read each session's agent list through the other entry.
4. Keeping the MySQL configuration available, start another real CLI process as `single`, and look at the startup result and the existing sessions.
5. Shut one replica down and confirm that it exits. On the surviving replica check `/readyz`, create and read back a new session, then send a user message to the session created earlier across the two entries, and observe the run and the call to the test model.

## Then

- The two main processes are ready at the same time, `GET /readyz` returns 200 for both, and `checks.mode_guard` is `null` for both. Both entries can receive business requests of the same product.
- The concurrent creates get the same `created` receipt, containing `request_id`, `session_id` and `main_agent_id`. The two entries read the same idle session, and the shared database keeps only one creation fact.
- The independent creates submitted through each of the two entries both actually land, and the other entry can read out the corresponding session's main agent.
- MySQL configured with `single` explicitly reports a startup configuration error and exits, before opening the business Store, starting execution processes or receiving HTTP requests; the existing session facts stay as they are.
- After one replica exits, the other still returns readiness 200, can create and read back a new session, and completes one run through one real HTTP call to the test model. The database is left with one user input, one `run.started` and one `run.ended` whose outcome is `completed`.

## Glossary

- **Session identity**: the session id determined by the same product caller and request id, together with the main agent id of this creation.
- **Deployment guard**: the fixed exclusive file lock used by local SQLite `single`. Business concurrency in a cluster is coordinated by database transactions and agent leases.
