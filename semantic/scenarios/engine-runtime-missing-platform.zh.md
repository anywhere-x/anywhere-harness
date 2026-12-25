---
id: engine-runtime-missing-platform
title: SDK 运行时在未指定引擎可执行文件时报告启动错误
proves: [RT-03]
edge: [服务接口：未提供引擎可执行文件路径就调 `startEngine`]
---

[English](engine-runtime-missing-platform.md) | 中文

<a id="given"></a>

## 前提

宿主已安装 `@anywhere-x/engine-runtime`，未设置 `ANYWHERE_ENGINE_BIN`。宿主的 `PATH` 中恰好存在名为 `anywhere-engine` 的程序。

<a id="when"></a>

## 经过

1. 产品调用 `startEngine()`，省略 `executablePath`。
2. 产品捕获启动拒绝，检查本轮的临时目录与进程。

<a id="then"></a>

## 应该看到

- 在创建数据根和子进程前拒绝启动。错误说明可通过 `executablePath` 或宿主的 `ANYWHERE_ENGINE_BIN` 指定路径。
- `PATH` 中的程序未被启动。
