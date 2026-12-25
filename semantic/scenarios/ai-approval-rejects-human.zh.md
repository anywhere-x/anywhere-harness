---
id: ai-approval-rejects-human
title: AI 审批不接受产品答复入口的人工答复
proves: [SV-06]
edge: [服务接口：`reviewer` 为 `ai` 的审批打到产品答复入口]
---

# AI 审批不接受产品答复入口的人工答复

[English](ai-approval-rejects-human.md) | 中文

<a id="given"></a>

## 前提

用一个真实引擎进程加脚本化模型服务复现。

一次审批已经挂起，开始那一行的审查者是 AI。

<a id="when"></a>

## 经过

1. 产品把这次审批打到审批答复入口，给出批准结论。

<a id="then"></a>

## 应该看到

- 入口按 `INVALID_ARGUMENT` 拒绝，并说明 AI 审批不接受人工答复（SV-06）。
- 流水里不写这次审批的结束行。

<a id="glossary"></a>

## 术语表

- **审批答复入口**：产品结束一次人的审批的入口。审查者是 AI 的审批不走这里。
