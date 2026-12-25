---
id: engine-runtime-cluster-deps
title: SDK 运行时的单机启动独立于集群服务
proves: [RT-04]
edge: [服务接口：集群形态的依赖缺失]
---

[English](engine-runtime-cluster-deps.md) | 中文

<a id="given"></a>

## 前提

宿主指定 Rust 引擎可执行文件。测试环境没有可用的 PostgreSQL、MySQL 或 Redis 服务。

<a id="when"></a>

## 经过

1. 产品不提供部署配置与部署模式覆盖，启动引擎，读取 `/healthz` 后停止。
2. 产品分别提供使用 PostgreSQL 和 MySQL 的完整 `cluster` 配置，指向隔离环境中不可达的数据库和 Redis，尝试启动。

<a id="then"></a>

## 应该看到

- 单机启动使用 SQLite 与进程内总线，返回健康状态并正常停止，期间不尝试连接集群服务。
- 配置的 `cluster` 模式原样传给引擎。集群服务缺失时，引擎拒绝启动。启动器报告启动失败，未改用 `single` 或自行安装服务。
