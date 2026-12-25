---
id: postgres-pool-warm-minimum
title: Connection-pool warm-up ends in bounded time once the minimum is reached
proves: [CF-15, N-07, N-13]
edge: [运行设施：PostgreSQL 最小连接数大于一]
---

# Connection-pool warm-up ends in bounded time once the minimum is reached

English | [中文](postgres-pool-warm-minimum.zh.md)

## Given

The deployment declares a minimum of two connections and a maximum of at least two; the database connects normally.

## When

1. Start the connection-pool warm-up, and observe how many connections have been created and whether the function completes.
2. Compare with the results for a minimum of one, for a failed connection and during shutdown.

## Then

- When the database is available, the warm-up reaches the declared minimum and returns, without repeatedly checking out and returning the same connection.
- On a connection failure or during shutdown it ends in bounded time, and leaks none of the resources it has checked out this time.
- The maximum capacity is always constrained by the configuration; the warm-up changes neither transaction nor lease semantics.

## Glossary

- Warm-up: proactively establishing the minimum number of connections declared by the deployment before normal use.
