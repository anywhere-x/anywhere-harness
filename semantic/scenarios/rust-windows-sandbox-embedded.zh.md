---
id: rust-windows-sandbox-embedded
title: 内嵌 Rust Engine 经 Local 实际执行 Windows 写限制
proves: [DV-09, DV-10, DV-13, DV-41]
---

[English](rust-windows-sandbox-embedded.md) | 中文

<a id="given"></a>

## 前提

普通 Windows 用户在 NTFS 的隔离目录启动 Rust Engine，由 Engine 启动相邻的 Rust Device 进程；以产品身份读能力并执行命令。宿主在工作区保护一个子目录。

<a id="when"></a>

## 经过

1. 被动探查能力，读取本 Runtime 的私有临时目录。
2. 申请整个工作区写入；对照显式授权私有临时目录和两个未保护的子目录。
3. 再次查询能力，随后收窄到一个子目录，同时配置另一目录的读拒绝。

<a id="then"></a>

## 应该看到

- 启动及被动探查不触发沙箱探测，能力报告 none；私有临时目录不是共享系统临时目录。
- 授权覆盖宿主拒绝子树时，目标命令未启动；分别授权未保护的子目录后，命令按真实的写限制执行。
- 二次探查回显完整的 Windows 部分写限制能力；收窄后另一个目录仍能读但不能写。
