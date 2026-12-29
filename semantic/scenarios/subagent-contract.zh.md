---
id: subagent-contract
title: 子代理契约：主从记录、交回结果、角色边界
proves: [SA-01, SA-02, SA-04, SA-06, SA-08, SA-11, SA-12]
edge: [地基：子代理试图再派遣子代理, 地基：子代理中途发消息后又交回结果]
---

# 子代理契约：主从记录、交回结果、角色边界

[English](subagent-contract.md) | 中文

<a id="given"></a>

## 前提

会话 `s-1`：主代理 `m` 派遣出子代理 `c-abc`（定义 `explore`）。
配置里的子代理定义有 `explore`（探查员）与 `reviewer`（审查员），各带
description（给模型看的用途说明）。

<a id="when"></a>

## 经过

1. 派遣：主代理写 `tool.dispatched` 记子代理编号；子代理的 `session.created`
   记主代理编号、派遣调用编号、模板名。主从事实记在两边流水里，查询关系物化到子代理自己的 view_agent 行。
2. 主代理的系统提示使用 `<available-subagent-templates>` XML 展示定义，每个定义一个 `<template>` 元素，带 name、label 和 description。模型按 label 和 description 选择定义，派遣时把元素的 name 作为 template 传入。续发时调用 `ListSubagents` 取得现有子代理的编号和状态。缺 description 或重名的定义在配置准入时拒绝。
3. 子代理跑完一次执行：以跨代理投递往主代理送一条结果，标题写明是哪个子代理、
   执行怎样结束，正文是结果。
4. 有人冒充别人给子代理发用户消息：拒绝——子代理只认它的主代理。
5. 子代理试图派遣：拒绝——它不能再派子代理。

<a id="then"></a>

## 应该看到

- 派遣不阻塞：主代理的派遣调用只有 `tool.dispatched` → `tool.ended`（SA-01）。
- 主从关系直接从子代理的 view_agent 行查询，主代理不维护子代理数组（SA-02）。
- 结果交回带唤醒标记，主代理按 D-02/D-07 读入或唤醒（SA-04）。
- 子代理列表不含主代理自己；显示名来自当前生效配置（SA-06）。
- 角色边界两道：清单里没有派遣工具，派发时再拒一次（SA-11）。
- 定义列表由 `<available-subagent-templates>` 包住，每个定义一个 `<template name="…" label="…">` 元素；元素的 name 就是模型传入的 `template`，没有元素叫 `subagent`（SA-12）。
