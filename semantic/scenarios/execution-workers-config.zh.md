---
id: execution-workers-config
title: 部署配置拒绝已退役的执行进程数量
proves: [EW-01, CF-13]
edge: [运行设施：部署配置声明已退役的执行进程数量]
---

[English](execution-workers-config.md) | 中文

<a id="given"></a>

## 前提

一份可启动的本机部署配置，工作目录与监听端口预先隔离。

<a id="when"></a>

## 经过

1. 在部署配置中写入 `server.execution_workers: 1`，启动引擎。
2. 检查退出状态、启动公告及工作目录。

<a id="then"></a>

## 应该看到

- 进程报告 `server.execution_workers` 已退役，启动失败。
- 进程未发布监听地址，工作目录中没有引擎数据库或部署锁。

<a id="glossary"></a>

## 术语表

- 部署配置：进程启动时选择和配置基础设施的声明。
