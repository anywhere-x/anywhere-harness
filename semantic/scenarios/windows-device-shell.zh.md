---
id: windows-device-shell
title: Windows 实际可用 Shell 的选择与模型语法声明
proves: [DV-21, CF-19]
---

[English](windows-device-shell.md) | 中文

<a id="given"></a>

## 前提

Windows 运行设备使用 PowerShell。选壳夹具提供 PowerShell 7 的标准安装位置、PATH 候选和系统 PowerShell 5.1。实机启动 Rust Device 并通过内嵌 Engine 向模型发送工作空间提醒。

<a id="when"></a>

## 经过

1. 分别提供可用、失败及不可运行的 PowerShell 候选，检查探测顺序与失败结果。用 Windows 实机验证系统 PowerShell 5.1。
2. 通过独立 cwd 传递包含特殊字符的工作目录。用选定的 PowerShell 执行命令并在交互终端收发输入。受限和普通命令都把中文文本传给外部进程，再读取其输出。调用方在命令环境传入 `MSYSTEM`。
3. 对照设备能力和系统信息。通过产品探活取得解释器路径和语法，再核对模型首轮收到的工作空间提醒。

<a id="then"></a>

## 应该看到

- 选壳按探测结果选择绝对路径。候选均失败时返回不可用结果。系统 PowerShell 5.1 可用。
- 命令在独立 cwd 下执行，解释程序在运行设备生命周期内固定。直接传入的 `MSYSTEM` 不改变解释器。包含中文的管道往返保留原文。
- 能力、系统信息和探活报告解释器的实际路径与语法。模型收到当前工作空间对应 Device 的系统、Shell 路径和语法。

<a id="glossary"></a>

## 术语表

- 可用 Shell 经过设备实际启动探测。
- `shell_syntax` 是设备生产方声明的命令语法说明。
