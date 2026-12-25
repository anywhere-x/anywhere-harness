---
id: engine-runtime-cluster-deps
title: The SDK runtime with cluster dependencies missing
proves: [RT-04]
edge: [服务接口：集群形态的依赖缺失]
---

English | [中文](engine-runtime-cluster-deps.zh.md)

## Given

The host designates a Rust engine executable. The test environment has no available PostgreSQL, MySQL or Redis service.

## When

1. The product provides neither deployment configuration nor a deployment-mode override, starts the engine, reads `/healthz` and then stops.
2. The product provides respectively a complete `cluster` configuration using PostgreSQL and one using MySQL, pointing at unreachable databases and Redis in an isolated environment, and attempts to start.

## Then

- The single-machine start uses SQLite and the in-process bus, returns a healthy status and stops normally, attempting no connection to cluster services meanwhile.
- The configured `cluster` mode is passed to the engine as it is. With cluster services missing, the engine refuses to start. The launcher reports the startup failure, neither switching to `single` nor installing services itself.
