---
id: engine-runtime-platform-fallback
title: SDK 运行时从已安装的平台包启动引擎
proves: [RT-02, RT-03]
edge: [服务接口：宿主未指定引擎可执行文件，且已安装当前平台的引擎平台包, 服务接口：宿主显式指定引擎可执行文件，且已安装当前平台的引擎平台包, 服务接口：平台包清单的平台或架构与当前不一致]
---

[English](engine-runtime-platform-fallback.md) | 中文

<a id="given"></a>

## 前提

宿主安装了 `@anywhere-x/engine-runtime`、入口包 `@anywhere-x/engine`，以及当前平台的平台包 `@anywhere-x/engine-<os>-<cpu>`。平台包携带引擎可执行文件及其旁边的设备执行器，以及写明其平台、架构和两个可执行文件各自摘要的清单。

<a id="when"></a>

## 经过

1. 宿主调用 `startEngine()`，不给 `executablePath`，也不设 `ANYWHERE_ENGINE_BIN`，随后读取就绪地址并停止。
2. 宿主把 `ANYWHERE_ENGINE_BIN` 设为另一个可执行文件，再次不带 `executablePath` 调用。
3. 在平台包的一份隔离副本中，宿主把清单改写为另一个平台，再次不带 `executablePath`、不设 `ANYWHERE_ENGINE_BIN` 调用 `startEngine()`。

<a id="then"></a>

## 应该看到

- 启动的程序恰好是当前平台平台包中的可执行文件，按 `process.platform` 和 `process.arch` 解析得到，连接地址来自它的实际就绪行。启动器没有尝试其他平台的平台包。设备执行器就在已启动的引擎旁边，正是引擎启动它的位置，其内容与清单为它声明的摘要一致。
- 宿主指定优先：第二次调用启动的是 `ANYWHERE_ENGINE_BIN` 指定的可执行文件，而不是平台包里的。
- 第三次调用不启动与当前平台不符的可执行文件：启动被拒绝，启动器不改试其他来源，被拒绝的启动不创建数据根和子进程。
