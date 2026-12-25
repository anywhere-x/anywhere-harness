---
id: fixed-mcp-invalid-tool-receipt
title: 固定 MCP 已送出但结果非法时保留结果未知
proves: [DE-06, TL-30]
---

[English](fixed-mcp-invalid-tool-receipt.md) | 中文

<a id="given"></a>

## 前提

固定设备通过已认证的反向连接接手 MCP 工具调用。上游收到了请求，设备能把配对的响应交回引擎。

<a id="when"></a>

## 经过

1. 分别让上游返回没有 `content` 的结果，以及含有未声明类型内容项并带工具状态更新的结果。
2. 分别对照一份不能确认副作用的 JSON-RPC 内部错误和一份有效 `isError: true` 的文字结果。
3. 等待每次执行持久结束，按原执行与调用身份核对流水、设备派发和上游收到的调用。

<a id="then"></a>

## 应该看到

- 两种非法结果均落为 `interrupted`，机器错误码为 `mcp_invalid_result`，派发阶段和结果确定性为 `sent/unknown`，不采纳工具状态更新。
- JSON-RPC 内部错误保留 `mcp_error` 和 `sent/unknown`，流水不公开上游错误文本。有效 `isError` 落为工具失败，原正文保留。
- 四次执行各只有一条对应的派发和结束流水，设备与上游各收到一次原调用。

<a id="glossary"></a>

## 术语表

| 术语 | 含义 |
|---|---|
| 已发送、结果未知 | 请求已到达执行点，但返回不足以确认工具实际结局。 |
