---
id: approval-suspend
title: 审批挂起与恢复：这一步没结束，租约先放开
proves: [A-01, A-02, A-04, D-04, R-03, T-23, W-04]
edge: [地基：解除阻塞的节点在恢复前崩溃]
---

# 审批挂起与恢复：这一步没结束，租约先放开

[English](approval-suspend.md) | 中文

<a id="given"></a>

## 前提

主代理 `m` 生效配置里有一条权限规则：工具 `Bash` 的结论是 `ask`（需要审批），审批截止时间 10 分钟。

<a id="when"></a>

## 经过

1. 用户消息唤起执行，第一步模型要调 `Bash`。
2. 工具插口按规则裁决为 `ask`：只写 `approval.started`（调用编号、完整待批准动作、为什么审批、截止时间），不写派发行，返回 Suspended。内核以 SUSPENDED 返回，这一步不结束（A-04）。
3. 推进者释放租约（W-04）。代理状态是执行中 + 挂起，`view_agent` 的未决阻塞里有这一条，巡检不会把它当成崩溃接手。
4. 用户批准，接入层调用 `resolve(阻塞编号, approved)`，写 `approval.ended(approved)`，单独提交。
5. 解除最后一个阻塞的节点抢租约、恢复这一步：从审批快照恢复原批准动作，首次提交派发行并交给工具执行。
6. 工具结束 → `tool.ended` → `step.ended` → 继续下一步。

<a id="then"></a>

## 应该看到

- 审批期间流水没有任何模型或工具的新行，租约表里这个代理没有行。
- `approval.started` 在 `tool.dispatched` 之前；批准恢复后仅有一行 `tool.dispatched`，两步之间没有重问模型。
- 恢复的是同一个 step（`step` 序号不变）。
- 用户拒绝时：`approval.ended(rejected)` → `tool.ended(denied)`，工具不再执行，模型看到拒绝原因（A-02）。
- 边角：解除阻塞的节点在恢复前崩溃，巡检发现「需要推进、没有租约」，由另一个节点恢复这一步（W-06），不重复写 `tool.dispatched`（来源键去重）。
