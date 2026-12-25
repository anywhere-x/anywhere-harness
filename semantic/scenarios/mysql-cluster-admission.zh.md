---
id: mysql-cluster-admission
title: MySQL 集群双进程同库准入、会话幂等与独立退出
proves: [CF-13, N-08, N-12, RQ-02, SK-01, SK-13]
edge: [运行设施：同一 MySQL 数据库启动多个真实 cluster 副本, 运行设施：真实进程以服务器数据库声明 single]
---

[English](mysql-cluster-admission.md) | 中文

<a id="given"></a>

## 前提

隔离的 MySQL 8 数据库和 Redis 可用。两份部署配置指向同一数据库与 Redis，声明 `cluster` 和各自的监听地址，满足集群就绪配置。一个已授权产品可以向两个入口发送请求，测试模型可以接收执行进程发出的真实 HTTP 调用。

<a id="when"></a>

## 经过

1. 从 CLI 分别启动两个真实 MySQL + Redis 主进程，通过各自的 HTTP 地址请求 `/readyz`。
2. 同一产品向两个主进程并发发送 `POST /sessions/create`，两次请求的编号和内容相同。用响应中的会话编号向两个入口调用 `/sessions/status/read`，再核对共享数据库中的创建事实。
3. 从两个主进程各提交一个独立的创建请求，再经另一入口读取各自会话的代理列表。
4. 保持 MySQL 配置可用，以 `single` 启动另一个真实 CLI 进程，查看启动结果和已有会话。
5. 关闭其中一个副本并确认它退出。在存活副本检查 `/readyz`，创建并读回新会话，再向此前跨入口创建的会话发送一条用户消息，观察执行和测试模型的调用。

<a id="then"></a>

## 应该看到

- 两个主进程同时就绪，`GET /readyz` 都返回 200，`checks.mode_guard` 都为 `null`。两个入口都能接收同一产品的业务请求。
- 并发创建得到同一份 `created` 回执，包含 `request_id`、`session_id` 和 `main_agent_id`。两个入口读取同一个空闲会话，共享数据库只留一份创建事实。
- 两个入口各自提交的独立创建都实际落库，另一入口可以读出对应会话的主代理。
- MySQL 配 `single` 明确报启动配置错误并退出，早于打开业务 Store、启动执行进程或接收 HTTP 请求，已有会话事实保持原样。
- 一个副本退出后，另一个仍返回就绪 200、可创建和读回新会话，并通过一次真实 HTTP 调用测试模型完成一次执行。数据库留下一个用户输入、一条 `run.started` 和一条结局为 `completed` 的 `run.ended`。

<a id="glossary"></a>

## 术语表

- **会话身份**：同一产品调用方和请求编号确定的会话编号，以及本次创建的主代理编号。
- **部署 guard**：本地 SQLite `single` 使用的固定独占文件锁。集群的业务并发由数据库事务和代理租约协调。
