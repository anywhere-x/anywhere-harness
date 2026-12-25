---
id: macos-local-terminal-login-shell
title: macOS 工作空间终端用账户登录 shell 启动
proves: [DV-21]
edge: [执行设备环境：macOS 从会话工作空间打开交互终端]
---

[English](macos-local-terminal-login-shell.md) | 中文

<a id="given"></a>

## 前提

macOS Rust Device 的系统账户登记为 `/bin/zsh`，选定一个隔离的工作目录并申请受限终端。

<a id="when"></a>

## 经过

1. 省略命令打开交互终端，在终端内读取进程和环境，尝试在授权内外写入。
2. 用显式命令再开终端，并执行一次普通前台命令。

<a id="then"></a>

## 应该看到

- 默认终端的实际进程是账户的 zsh，加载登录与交互启动文件，默认 `SHELL` 与进程一致，当前目录来自请求。
- 登录启动和终端内命令受相同写入边界约束。
- 显式终端和前台命令都由设备声明的 `/bin/sh` 解释。

<a id="glossary"></a>

## 术语表

- 登录 shell：系统账户登记的命令解释器，以登录模式读取相应启动文件。
