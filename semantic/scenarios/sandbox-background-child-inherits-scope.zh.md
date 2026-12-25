---
id: sandbox-background-child-inherits-scope
title: 后台子 Shell 继承命令的沙箱路径约束
proves: [DV-11]
edge: [执行设备环境：命令里 `sh -c "… &"` 再起子进程]
---

[English](sandbox-background-child-inherits-scope.md) | 中文

<a id="given"></a>

## 前提

一台真实 Rust 设备在 macOS 上使用 Seatbelt。命令的可写范围仅有测试数据根。数据根里分别有可读文件和显式拒绝读取的测试文件。

<a id="when"></a>

## 经过

1. 在沙箱内启动一个后台子 Shell，并等待子 Shell 结束。
2. 后台子 Shell 读取普通文件并在数据根内写入完成标记。它随后尝试读取拒绝路径及写入数据根之外的普通测试路径。

<a id="then"></a>

## 应该看到

- 后台子 Shell 可以进行已授权的读写。父 Shell 收到子 Shell 的成功退出状态，数据根内的标记内容可读。
- 对于显式拒绝的读取和数据根外的写入，操作系统均拒绝。拒绝文件字节保持原值，数据根外没有新增测试文件。

<a id="glossary"></a>

## 术语表

- **后台子 Shell**：在父命令中用 `&` 启动并由该父命令等待的另一个 Shell 进程。
