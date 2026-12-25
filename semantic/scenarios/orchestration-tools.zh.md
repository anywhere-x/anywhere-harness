---
id: orchestration-tools
title: 编排工具：派遣、续发、停止、查看
proves: [BL-01, BL-02, BL-03, BL-05, BL-07, BL-09, BL-10, BL-18, BL-20]
edge: [工具与权限：派遣的模板名不在列表里, 工具与权限：续发的目标在分叉前缀里派遣过、新会话里不存在]
---

# 编排工具：派遣、续发、停止、查看

[English](orchestration-tools.md) | 中文

<a id="given"></a>

## 前提

会话 `s-1` 的主代理 `m`，生效配置的子代理定义列表里有 `explore` 与 `reviewer`。

<a id="when"></a>

## 经过

1. 模型调用 `DispatchSubagent`（template=explore，task=查日志）。
   引擎校验模板名、推导子代理编号、写 `tool.dispatched`，与它同一事务写一条
   创建子代理的跨代理投递，立刻 `tool.ended` 交回 `agent_id` 与 `dispatched`。
2. 模型调用 `SendSubagentMessage` 续发给它：写一条续发投递，返回 `sent`。
3. 模型调用 `StopSubagent`：目标在跑 → 写停止投递，返回 `stopping`；
   目标空闲 → 立即成功返回 `idle`，不写投递。
4. 模型调用 `ListSubagents` / `SubagentStatus` 查看：只读，不改任何代理。

<a id="then"></a>

## 应该看到

- 派遣不阻塞：调用立刻结束，子代理在别处推进（BL-02）。
- 模板名不在列表里、必填参数缺失、推导编号撞号，都在派发之前拒绝并说明原因（BL-01、BL-03）。
- 续发与停止的目标不存在时按 `agent_not_found` 拒绝（BL-05、BL-07）。
- 子代理调不到派遣、续发、停止（清单已裁剪，派发时再校验一次）（BL-09）。
- 查看类工具只读已提交的最近工作轮次和 Todo 状态，摘要先脱敏再裁剪；不带原始参数、命令、思考或工具结果正文（BL-18、BL-20）。
