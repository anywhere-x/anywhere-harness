---
id: environment-notice
title: 环境提醒：基线、换模型、切设备、工具源失败与恢复
proves: [CF-19, R-10, R-11]
---

# 环境提醒：基线、换模型、切设备、工具源失败与恢复

[English](environment-notice.md) | 中文

<a id="given"></a>

## 前提

会话 `s-71`，主代理 `m`，装配的生产方列表里注册了环境提醒（`source=environment`）。
用一个真实引擎进程加脚本化模型服务复现。

<a id="when"></a>

## 经过

1. **基线**：首个步边界，工具状态里没有 `environment` 键——注入基线
   （`model_init`、`permission_init`、`workspace_init`），同时把快照写进
   `environment` 键。模型第一步就看得到自己是什么模型、什么权限、在哪台设备。
2. **换模型**：执行中途用户换了模型（下一条用户消息带新配置）；读入生效后
   的下一个步边界，快照比较出模型身份差异，注入 `model_switch`（附原模型）。
   这一步问模型时新模型已经知道自己是新模型。
3. **换工作位置**：第 k 步的模型请求正在进行，产品提交选中另一空间的配置。该步的工具仍在原空间执行。第 k+1 步读入配置，模型请求中的 `workspace_switch` 位于上一工具结果之后。
4. **工具源失败与恢复**：某 MCP 源准备失败，`tools.resolved` 记 status=failed；
   下一个边界注入 `tool_unavailable`（名字与原因）。之后配置修好、准备成功，
   再注入 `tool_recovered`。配置里删掉这个源后，快照只取当前装配里配置着的
   源，不再提醒它。
5. **版本号变化**：升级后快照字段变了（格式版本号对不上），重新注入一次
   基线，不误报为"环境变了"。

<a id="then"></a>

## 应该看到

- 每条提醒都是 `input.received`（kind=system_notice、source=environment），
  来源键 `environment:{执行编号}:{步号}`，接手重放不重复。
- 无变化不注入：连续几个边界快照相同，流水里没有新提醒行。
- 各类环境提醒正文使用 Markdown 标题与字段：模型切换带原模型和当前模型，
  权限提醒保留权限说明，工具源不可用带名称与已有原因，恢复提醒对应同一源；
  发给模型时保留标准 `system-reminder` 包装和原 `kind`，正文原样传递。
- 三种情况下（换模型、切设备、工具源失败），内存上下文都等于
  `context_for()` 重建（V-18）。
