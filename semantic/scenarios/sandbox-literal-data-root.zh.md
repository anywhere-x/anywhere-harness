---
id: sandbox-literal-data-root
title: Seatbelt 将含引号和反斜杠的数据根作为字面路径
proves: [DV-13]
edge: [执行设备环境：路径里带引号或反斜杠的数据根]
---

[English](sandbox-literal-data-root.md) | 中文

<a id="given"></a>

## 前提

本机 Rust 设备已验证 Seatbelt。测试目录的名称包含引号和反斜杠。

<a id="when"></a>

## 经过

1. 将该目录作为数据根和可写根发起带沙箱策略的命令。原命令读取一个普通文件，并启动独立子 Shell 尝试读显式拒绝的文件及写入根外文件。
2. 另以含同样特殊字符的目录作为显式写允许路径和命令工作目录。命令在目录内写入测试文件，并尝试覆盖被显式拒绝写入的文件。

<a id="then"></a>

## 应该看到

- 沙箱策略按字面路径生效。允许的读取和写入成功，根外文件未创建，显式拒绝的文件未被读取或改写。

<a id="glossary"></a>

## 术语表

- **Seatbelt**：macOS 上由设备为命令施加路径限制的操作系统沙箱。
