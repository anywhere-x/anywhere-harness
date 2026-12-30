---
id: live-tool-output-not-trimmed
title: 前台工具运行时的实时输出完整保留
proves: [SV-13]
---

[English](live-tool-output-not-trimmed.md) | 中文

<a id="given"></a>

## 前提

一个前台工具在执行中持续输出，产品订阅了这个代理的事件流。输出将增长到超过 65536 个字符。

<a id="when"></a>

## 经过

1. 工具写到超过 65536 个字符；产品按顺序应用每一个 `live` 帧。
2. 工具仍在运行时，产品断线并重连。
3. 工具结束，结果提交。

<a id="then"></a>

## 应该看到

- `tool_output` 条目的 `text` 保留到此刻收到的每一个字符，从第一个起；头部没有被裁掉，`dropped` 保持 `0`（SV-13）。
- 每次追加的 `offset` 等于持有文本的长度，帧依次应用、不出现偏移不符（SV-13）。
- 重连后 `live_snapshot` 带着 `tool_output` 条目及到此刻的完整文本，后续帧从这里继续（SV-13、SV-03）。
- 工具结束后，它的卡片由已提交的结果取代，`tool_output` 条目被移除（SV-13）。

<a id="glossary"></a>

## 术语表

- **实时输出**：前台工具执行中交回的文本，在结果提交前展示。
