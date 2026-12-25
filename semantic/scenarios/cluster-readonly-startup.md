---
id: cluster-readonly-startup
title: Starting several cluster replicas with a read-only root and working directory and no writable volume
proves: [CF-13, N-11, N-12, N-15]
edge: [运行设施：只读 root 和 cwd、无可写卷启动多个 cluster 副本, 运行设施：真实进程以 SQLite 声明 cluster]
---

English | [中文](cluster-readonly-startup.zh.md)

## Given

The program resources, the external deployment YAML, the root filesystem and the working directory are all read-only, and every local filesystem write is forbidden, including under `/tmp`; there is no `emptyDir` or shared writable volume. The deployer injects PostgreSQL, Redis and the necessary secrets only through the read-only YAML and env/Secret; the replicas all point at the same database and canonical schema, explicitly declare cluster and disable local devices. No file log directory is configured, and no local Runtime is required. The external model and device endpoints are reachable from every replica; stdout/stderr is collected by the host.

Each replica is one HTTP main process supervising an explicitly configured number of execution processes. The read-only environment here is a verifiable permission precondition; a directory happening not to change yet is not accepted in place of the write ban.

## When

1. Start two cluster replicas in the environment above, observing for each the startup, readiness and process logs of the main process and of every execution process.
2. Send the same business request repeatedly from different replicas, wait for an agent to complete one observable run, and read the run state and live progress through either replica.
3. Shut one replica down and start a replacement, observing its execution processes exiting and the new replica becoming ready; the other replica keeps serving.
4. In the same write-forbidden environment, try separately to declare a real cluster with SQLite, or to start with the necessary PostgreSQL/Redis declarations missing.

## Then

- Both legitimate replicas and all their execution processes start normally and reach readiness; an identical configuration is not wrongly refused because of a local directory, a startup lock or a duplicate replica.
- From loading the configuration, canonicalisation and process startup through readiness and replacement, there is no local filesystem write attempt anywhere; no node lock, deployment lock, log, bytecode cache or temporary directory is created, and writes are not moved to `/tmp`, `emptyDir` or a shared volume either. Logging keeps going to stdout/stderr.
- A repeated request produces the corresponding run only once; the execution right and commits are still protected by the database lease and the idempotency rules; several replicas can read a consistent persistent result, and a live hint does not become a permission to execute.
- Shutdown and replacement obey the rules for the actual exit of execution processes and for lease hand-over; the surviving replica keeps serving, and the replacement replica needs no local data volume or startup-lock directory.
- An illegal cluster configuration is explicitly refused at the startup boundary, before any SQLite temporary directory, lock or execution process is prepared; the error echoes no connection string, key or other secret. Trusted embedded multi-node SQLite tests are not forbidden by this.

## Glossary

- **Read-only startup**: as in runtime facilities N-15; the program and the configuration are allowed to be read, local filesystem writes are forbidden, and the external database remains writable.
- **Replica**: one deployment instance made up of one HTTP main process and all the execution processes it supervises.
- **Stream logging**: the stdout/stderr handed to the host for collection; explicit file logging is still accepted separately per foundation CF-27.
