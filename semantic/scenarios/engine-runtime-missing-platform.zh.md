---
id: engine-runtime-missing-platform
title: SDK 运行时在没有任何引擎可执行文件可用时报告启动错误
proves: [RT-03]
edge: [服务接口：宿主未指定引擎可执行文件，当前平台的引擎平台包也未安装或不可用]
---

[English](engine-runtime-missing-platform.md) | 中文

<a id="given"></a>

## 前提

宿主已安装 `@anywhere-x/engine-runtime`，既没有传 `executablePath`，也没有设置 `ANYWHERE_ENGINE_BIN`。当前平台的平台包 `@anywhere-x/engine-<os>-<cpu>` 未安装。宿主的 `PATH` 中恰好存在名为 `anywhere-engine` 的程序，同级目录里还有一个带已编译 `anywhere-engine` 的源码树。

<a id="when"></a>

## 经过

1. 产品调用 `startEngine()`，省略 `executablePath`。
2. 产品捕获启动拒绝，检查本轮的临时目录与进程。

<a id="then"></a>

## 应该看到

- 在创建数据根和子进程前拒绝启动。错误指出两个来源：宿主指定（`executablePath` 或 `ANYWHERE_ENGINE_BIN`）和当前平台的 `@anywhere-x/engine-<os>-<cpu>`。
- `PATH` 中的程序未被启动。启动器不在任何约定位置查找引擎，也不使用同级的源码树或构建目录。
