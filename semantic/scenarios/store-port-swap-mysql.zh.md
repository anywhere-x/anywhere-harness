---
id: store-port-swap-mysql
title: 存储端口第三个实现：MySQL 8 跑同一套契约，引擎代码不改
proves: [N-07, N-08, N-09]
edge: [运行设施：服务端部署把 SQLite 换成 MySQL（8.0+）]
---

# 存储端口第三个实现：MySQL 8 跑同一套契约，引擎代码不改

[English](store-port-swap-mysql.md) | 中文

<a id="given"></a>

## 前提

用一个真实引擎进程加脚本化模型服务复现。装配注册见 `packages/engine/crates/engine-server/src/assembly.rs`（store 分支）与
`packages/engine/crates/engine-server/src/config/deployment.rs`（`StoreSettings`）。

<a id="when"></a>

## 经过

1. 服务端部署把 SQLite 换成 MySQL（8.0+，InnoDB、utf8mb4）：换的是端口实现
   （`packages/engine/crates/engine-store/src/providers/mysql/`，按表族拆分），引擎代码一行不改（N-07）。
2. MySQL 的会话级 GET_LOCK 用于取号和会话串行。可能持锁的业务连接归还池之前
   执行 `RELEASE_ALL_LOCKS()`，清理期仍受原借用期限约束，其他空闲连接可继续借用。
   从未执行命名锁操作的内部借用直接归还。
3. 两个节点同时抢同一个代理的租约：条件更新保证恰好一个成功（N-08）——
   快钟节点抢不走慢钟节点的未过期租约，数据库时间是唯一裁判（N-04）。

<a id="then"></a>

## 应该看到

- 同一份契约测试套在第三个实现上 162 用例全绿，行为与前两个实现一一对应
  （N-09）。
- 抢租约没有平局（N-08）；PG 与 SQLite 的契约回归不因共享模块改动而变红。

<a id="glossary"></a>

## 术语表

- **端口实现**：满足 `packages/engine/crates/engine-store/src/store/` 中端口 trait 的一个数据库后端；引擎只依赖端口。
- **GET_LOCK**：MySQL 的会话级命名锁；PG 的 advisory lock 是事务级的，语义差异
  由池的归还路径统一抹平。
- **契约套件**：`anywhere-engine-store` 的 `database-contract-tests`（`packages/engine/crates/engine-store/tests/`），三种实现跑同一份用例。
