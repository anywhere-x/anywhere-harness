---
id: timeline-long-model-text
title: 历史完整保留长模型正文与思考
proves: [V-13, SV-02]
---

[English](timeline-long-model-text.md) | 中文

<a id="given"></a>

## 前提

一次执行会提交超过工具预览上限的模型正文、思考和工具结果。

<a id="when"></a>

## 经过

1. 执行结束后，产品打开这次执行的历史详情。

<a id="then"></a>

## 应该看到

- 模型正文和思考逐字节与原始文本一致。
- 工具结果的消息正文仍为有界预览，截断处带省略号。
