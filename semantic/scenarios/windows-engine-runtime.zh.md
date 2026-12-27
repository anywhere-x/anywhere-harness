---
id: windows-engine-runtime
title: Windows x64 宿主指定 Rust 引擎并通过私有控制管道停止
proves: [RT-01, RT-02, RT-03, RT-05, RT-06]
---

[English](windows-engine-runtime.md) | 中文

<a id="given"></a>

## 前提

Windows x64 宿主从安装的 SDK 包启动同平台 Rust 引擎。引擎安装目录和数据根含空格与中文，请求由本机 HTTP 发出。

这个故事在 Windows x64 测试主机上讲述，它的测试也只在那里运行。在其他主机上该测试不运行，证据记为未运行，因此上面五条约束在 Windows 上闭环，在别处保持未闭环，直到有 Windows 主机运行过它。同样这些约束在 POSIX 上的那一半，在 `engine-runtime-launch` 中讲述。

<a id="when"></a>

## 经过

1. 宿主明确指定引擎可执行文件，从独立安装目录启动。用实际就绪地址读取健康状态。
2. 正常调用停止。另一次启动后关闭父进程持有的 stdin 控制管道，等待引擎退出。
3. 另一次启动不传 `executablePath`，且未安装当前平台的引擎平台包。

<a id="then"></a>

## 应该看到

- 启动器使用宿主提供的 Windows x64 引擎，HTTP 连接地址来自完整的就绪行。
- 固定停止帧和父端 EOF 均触发引擎优雅退出。停止结果在子进程实际退出后返回。
- 未提供路径时在创建进程前拒绝启动，错误指出两个来源：`executablePath` 参数和当前平台的 `@anywhere-x/engine-<os>-<cpu>`。

<a id="glossary"></a>

## 术语表

- **控制管道**是仅父子进程持有的 stdin 通道，用于通知引擎进入停止流程。
