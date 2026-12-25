---
id: context-response-budget
title: 当前上下文整体超过响应上限时整次读取被拒绝
proves: [SV-14, SK-10]
edge: []
---

[English](context-response-budget.md) | 中文

<a id="given"></a>

## 前提

产品持有当前凭证，拥有一个配置已生效的会话和一个只有背景的新会话。

<a id="when"></a>

## 经过

1. 通过普通产品 JSON 请求创建包含大块背景的新会话，再读取它的当前上下文。
2. 读取另一个会话的当前上下文。它的调试投影可以单独编码，加入完整背景与来源条目后超过 16 MiB。
3. SDK 处理读面拒绝。产品随后读取一份在限额内的上下文。

<a id="then"></a>

## 应该看到

- 普通产品 JSON 创建按 SK-10 受理。两个超限的上下文读取都返回 HTTP 400 `CONTEXT_TOO_LARGE`，没有部分背景或条目。
- SDK 将拒绝交付为原状态码、原错误码的 `EngineError`。在限额内的读取保留完整可回灌背景。

<a id="glossary"></a>

## 术语表

- **响应上限**：完整成功响应编码为 UTF-8 JSON 后所占的最大字节数。
