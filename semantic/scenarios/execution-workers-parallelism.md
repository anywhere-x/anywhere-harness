---
id: execution-workers-parallelism
title: One Rust engine process carries HTTP and the concurrent advancing of several agents
proves: [EW-01, EW-02, N-10, N-12]
edge: [运行设施：同一节点并发推进多个代理]
---

English | [中文](execution-workers-parallelism.zh.md)

## Given

Locally SQLite is used, and in the cloud PostgreSQL with Redis. The two deployments use the same repeatable task load; the model and tools are called through real ports, and each set of data and listening addresses is isolated.

## When

1. Start the node, send in several agent tasks from the same HTTP entry, and keep reading state and progress.
2. Record the process tree, the number of tasks completed per unit time, CPU, memory and latency during the run.
3. Shut down normally and restart. Start one more local node on the same data directory, and two cluster nodes sharing the cluster configuration but with different listening addresses.

## Then

- Each node provides HTTP, patrol and agent advancing by one Rust process. Several agents each advance and get a unique result.
- The record includes the throughput and resource usage of the node itself, and single-machine, cloud and different concurrency loads can be compared by the same measure.
- The restart obtains a new node id. A second local node on the same SQLite data directory is refused by the deployment guard. Same-configuration cluster replicas each start, and contend by database lease.

## Glossary

- Node: one Rust engine process.
- Resource usage: the measured CPU and memory recorded with the whole engine process as the unit.
