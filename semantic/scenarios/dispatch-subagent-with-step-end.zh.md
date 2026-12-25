---
id: dispatch-subagent-with-step-end
title: 派遣子代理是本步唯一调用时随步收尾提交
proves: [C-03, C-05, R-03, SA-01, SA-02, SA-03]
edge: [地基：派遣子代理且为本步唯一工具调用, 地基：派遣之后、子代理登记之前查子代理列表或快照]
---

# 派遣子代理是本步唯一调用时随步收尾提交

[English](dispatch-subagent-with-step-end.md) | 中文

<a id="given"></a>

## 前提

主代理这一步只有 SA-01 的派遣调用，没有其他工具调用，也不经过审批。子代理定义在当时的定义列表里。`step.started` 与 `model.call` 还在待随行缓冲里。

<a id="when"></a>

## 经过

1. 裁决放行，引擎完成这次派遣并结束这一步。
2. 同一次提交写入本步流水、跨代理投递，并登记 `creation_state=dispatched`。
3. 另一次相同形状的提交在写入后回滚。

<a id="then"></a>

## 应该看到

- 成功的那次提交同时含有 `step.started`、`model.call`、`tool.dispatched`、`tool.ended`、`step.ended`、跨代理投递和 `creation_state=dispatched`。
- 回滚后这些都不存在：没有这一步的流水，没有这次投递，也没有 `dispatched` 登记。
- `session.created` 仍在投递生效之后才出现。成功提交后、子代理登记之前，列表上是「已派遣、尚未登记」。
- 不另有一次只含 `tool.dispatched` 的提交。

<a id="glossary"></a>

## 术语表

- **派遣**：SA-01 的主代理调用，结果是已派遣和子代理编号，不写等待。
- **已派遣、尚未登记**：子代理清单上 `creation_state=dispatched` 的那一行（SA-06）。
