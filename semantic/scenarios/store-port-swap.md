---
id: store-port-swap
title: Swapping and contending storage ports - SQLite to Postgres without changing the engine, contending for a lease has exactly one winner
proves: [N-07, N-08, N-09]
edge: [运行设施：服务端部署把 SQLite 换成 Postgres, 运行设施：两个节点同时抢同一个代理的租约, 运行设施：端口方法被实现方改了签名]
---

# Swapping and contending storage ports - SQLite to Postgres without changing the engine, contending for a lease has exactly one winner

English | [中文](store-port-swap.zh.md)

## Given

Reproduce with a real engine process plus a scripted model service.

## When

1. The server-side deployment swaps SQLite for Postgres: what is swapped is
   the port implementation, and not one line of engine code changes (N-07).
2. Two nodes contend for the same agent's lease at the same time: the storage
   port's conditional update guarantees that exactly one succeeds (N-08).
3. A port method's signature is changed by the implementer: the contract test
   goes red (N-09) — a contract is not documentation, it is an agreement
   that raises an alarm.

## Then

- The same contract test suite behaves one-to-one on both implementations
  (N-09).
- Contending for a lease has no tie (N-08).

## Glossary

- **Storage port**: the engine's abstract port for "storing and retrieving
  facts"; SQLite and Postgres are its two implementations.
