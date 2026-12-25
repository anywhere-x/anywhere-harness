---
id: manual-compaction-small-context
title: 主动压缩时原文能放进保留预算，直接结案
proves: [CP-03, CP-12, CP-16]
edge: [地基：主动压缩时全部活条目可放进保留预算]
---

[English](manual-compaction-small-context.md) | 中文

<a id="given"></a>

## 前提

代理空闲，当前上下文已有问答。用户提交一条主动压缩请求。

<a id="when"></a>

## 经过

1. 先令保留预算恰好等于活条目的 token 估算总量，读入主动压缩请求并推进执行。
2. 再用比总量少一个 token 的预算提交新压缩请求。

<a id="then"></a>

## 应该看到

- 第一次请求保留全部原文，无摘要调用和设备留档。流水和时间线按原请求编号交付 `skipped`，`reason` 为 `Context fits within the reserve budget. Compaction was skipped.`。纯压缩执行正常收尾。
- 第二次请求使用正常压缩流程，模型收到切点前的原文并生成摘要。

<a id="glossary"></a>

## 术语表

- **保留预算**：一次压缩后预留给原文的 token 数量。
