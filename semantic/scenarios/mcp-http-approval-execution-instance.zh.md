---
id: mcp-http-approval-execution-instance
title: 固定 HTTP MCP 等待审批时原执行实例退出
proves: [TL-30]
edge: [工具与权限：固定 HTTP MCP 等待审批时原执行实例退出]
---

[English](mcp-http-approval-execution-instance.md) | 中文

<a id="given"></a>

## 前提

工具源固定在一台已认证的设备上。两次独立调用分别进入人工审批。

<a id="when"></a>

## 经过

1. 保持原执行实例和当前授权，批准第一次调用。
2. 第二次调用等待审批时，关闭设备执行实例。让新的实例在同一连接入口上线，再批准第二次调用。

<a id="then"></a>

## 应该看到

- 第一次调用沿用审批时的绑定和参数，完成后返回结果。
- 第二次调用以 `RUNTIME_INSTANCE_MISMATCH` 结束。没有工具派发行，新实例没有接到该调用。

<a id="glossary"></a>

## 术语表

- **执行实例**：设备 Runtime 的一次运行，拥有本次调用使用的连接和句柄。
