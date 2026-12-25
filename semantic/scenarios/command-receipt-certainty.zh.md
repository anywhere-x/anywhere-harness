---
id: command-receipt-certainty
title: 只有一致的命令回执能确定执行结果
proves: [EX-04]
edge: [执行设备环境：启动命令的回执状态与结果确定性矛盾]
---

[English](command-receipt-certainty.md) | 中文

<a id="given"></a>

## 前提

引擎已发送设备请求，并能核对回执的请求、设备与 Runtime 身份。调用涵盖 `exec` 和 `terminal.open`。

<a id="when"></a>

## 经过

1. 设备回报完成、执行前拒绝或实际运行后失败。命令可能以非零退出码结束。
2. 收到省略失败确定性的旧远端回执。
3. 收到完成但缺少确定性、拒绝却声明已知结果、或失败回报互相矛盾的回执。

<a id="then"></a>

## 应该看到

- 完成须声明 `known`，执行前拒绝声明 `not_executed`。实际结果无法确认时声明 `unknown`，非零退出码仍可作为已知命令结果。
- 缺失的失败确定性按未知处理。
- 矛盾回执被拒绝。已发送请求仍为结果未知。
