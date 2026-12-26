---
id: local-device-channel-recovery
title: 本机设备通道失效后引擎恢复设备
proves: [EW-04, EW-05]
edge: [运行设施：本机设备子进程意外退出]
---

[English](local-device-channel-recovery.md) | 中文

<a id="given"></a>

## 前提

宿主带着部署配置启动了本机引擎，以 `server.local_runtime.device_executable` 指明了设备可执行文件。引擎已就绪，产品可以通过本机 Runtime 读取文件。

<a id="when"></a>

## 经过

1. 使引擎拥有的设备子进程意外退出。
2. 等待引擎完成本机 Runtime 配对，然后读取同一文件。
3. 正常关闭引擎。

<a id="then"></a>

## 应该看到

- 诊断日志记录通道首次关闭阶段和设备退出状态。
- 同一引擎继续工作。旧设备退出后引擎启动并核验新实例，同一设备下的新读取成功。
- 引擎关闭时回收新设备子进程。

<a id="glossary"></a>

## 术语表

- **配对**：引擎核验设备身份、能力和私有通道协议的启动步骤。
