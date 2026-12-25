---
id: dispatch-subagent
title: 派遣子代理：调用编号定编号，投递建子代理
proves: [SA-01, SA-02, SA-03, SA-04, SA-14, O-01, O-03]
edge: [地基：主代理派遣后、子代理创建前崩溃]
---

# 派遣子代理：调用编号定编号，投递建子代理

[English](dispatch-subagent.md) | 中文

<a id="given"></a>

## 前提

主代理 `m` 的配置带子代理定义列表：[{name: `explore`, label: 探索者}]；权限规则放行 `DispatchSubagent`。

<a id="when"></a>

## 经过

1. 模型调用 `DispatchSubagent`（template=explore，task=「查 3 个日志文件」，task_title=「查日志」），调用编号 `call-77`。
2. 工具插口裁决放行，提交 `tool.dispatched`，同一事务由提交口写一条「创建子代理」跨代理投递（O-01）。
3. 工具立即结束：结果是 `agent_id` 和 `dispatched`，不为子代理写 `wait.started`（SA-01）。
4. 投递生效（一个事务）：在子代理流水写 `session.created`（`parent_agent_id`=m、`parent_call_id`=call-77、`name`=explore），在子代理收件箱写任务（用户消息，标题「查日志」），并删除这条投递（O-03）。
5. 子代理执行完，`run.ended(completed)`，以跨代理投递把结果送进主代理收件箱（消息类别 = 子代理结果，带唤醒）。主代理下一个步边界读入。

<a id="then"></a>

## 应该看到

- 子代理编号 = `c-` + SHA-256（会话编号 `0x00` `call-77`）十六进制前 12 位；主代理流水 `tool.dispatched.child_agent_id` 与子代理 `session.created` 的行号、投递内容三处一致（SA-14）。
- 重放同一投递：目标行已有同一个来源键（投递编号），按「已生效」处理，只删除投递，不会再建一个子代理（O-03）。
- 边角：主代理派遣后、投递生效前崩溃，接手节点重试投递，只建出一个子代理；主代理的 `tool.ended` 结果里的编号与子代理实际编号相同（SA-15 冲突时拒派，不换号）。
- 主代理这次执行没有因为子代理挂起，执行照常推进到 `run.ended`。
