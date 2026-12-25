---
id: fixed-mcp-unavailable-device
title: 固定设备不可用于 MCP 时不改送其他设备
proves: [TL-28, TL-30]
edge: [工具与权限：固定设备引用未知、离线、凭证无效或宿主拒绝操作]
---

[English](fixed-mcp-unavailable-device.md) | 中文

<a id="given"></a>

## 前提

固定设备 HTTP MCP 声明了明确的执行设备。代理还有另一台可用设备作为工作空间。

<a id="when"></a>

## 经过

1. 分别用未知设备引用、宿主明确禁止 MCP 的设备、设备无效凭据和已离线的设备准备工具源。
2. 等待四次执行持久结束，读取工具源发现记录并核对上游实际收到的请求。

<a id="then"></a>

## 应该看到

- 每次工具源发现都明确失败，分别保留 `DEVICE_NOT_FOUND`、`PERMISSION_DENIED`、`CREDENTIAL_INVALID` 和 `DEVICE_UNREACHABLE`。
- 没有工具派发或外部等待。上游 MCP 没有收到连接或调用，工作空间设备和引擎均未代为执行。

<a id="glossary"></a>

## 术语表

| 术语 | 含义 |
|---|---|
| 工具源发现 | 执行开始时确认外部工具源是否可用和它提供的清单。 |
