---
id: hook-step-injection
title: 步边界钩子：注入走收件箱，本步就能看到，失败按声明的处置
proves: [HK-01, HK-02, HK-06, HK-10, V-26]
edge: [工具与权限：`step_boundary` 处理者写了 `matcher`, 工具与权限：`step_boundary` 处理者把 `on_failure` 写成 `deny`, 工具与权限：同步处理者没写 `on_failure`, 工具与权限：执行开始那次 `step_boundary`, 工具与权限：崩在"注入已写、`run.started` 未提交", 工具与权限：执行开始与第一个步边界步号同为 0, 工具与权限：`step_boundary` 答 `inject`, 工具与权限：两个 `step_boundary` 处理者都答 `inject`, 工具与权限：同一读入点崩溃接手重进, 工具与权限：`step_boundary` 钩子超时，声明的 `on_failure` 是 `pass`, 工具与权限：`step_boundary` 钩子超时，声明的 `on_failure` 是 `fail`, 工具与权限：`step_boundary` 钩子想唤醒或写工具状态, 工具与权限：`step_boundary` 注入的内容想让上一步看到]
---

# 步边界钩子：注入走收件箱，本步就能看到，失败按声明的处置

[English](hook-step-injection.md) | 中文

<a id="given"></a>

## 前提

会话 `s-71` 已建好，主代理 `m`。生效配置的 `hooks` 数组中有两个同步的 `step_boundary` 处理者：
`banner`（`on_failure: pass`，第 1、2 步的边界回 `inject`，带标题"运营公告"与一段正文）
和 `quiet`（回 `pass`）。产品另配了一个 `pre_tool` 处理者 `guard`，用来确认
`step_boundary` 不按工具名筛。模型按脚本推进。

<a id="when"></a>

## 经过

1. 执行开始那次读入之前，引擎先调 `step_boundary` 的处理者（并发）：请求带 `event`、`event_id`、`session_id`、`agent_id` 和 `payload`。载荷声明
   `phase: initial`、唤起执行的产品消息（`request_id`、`kind: message`、标题与正文）
   及 `context_compacted: false`。
   配置取唤起消息带来的那份——代理第一次执行也能收到公告。
2. `banner` 回 `inject`：引擎把注入行**并入 `run.started` 与读入的同一事务**——
   消息类别"系统通知"、标题"运营公告"、正文那段文字、不唤醒，来源键
   `hook:banner:{执行编号}:exec_start`。`quiet` 回 `pass`，什么都不写。
3. 这次读入按到达顺序把待读消息与注入行一起读成 `input.received`，因此第 1 步
   问模型时，输入里先有用户消息、紧跟这段公告。
4. 第 2 步之前（读入点 `step:1`），收件箱里另有一条早到的用户消息：读入按到达顺序
   处理——用户消息在前、`banner` 这次的注入行在后，两条都进这一步的上下文。
5. 第 3 步之前 `banner` 超时（声明的 `on_failure` 是 `pass`）：这一步不注入，
   失败原因进诊断，执行继续。
6. 换一份配置：`banner` 的 `on_failure` 改成 `fail`，第 4 步之前再次超时：
   这次执行按失败收尾，错误正文里有失败原因。
7. 另一次执行在两个读入点之间成功压缩。观察随后两个读入点发给 Hook 的 `context_compacted`。

<a id="then"></a>

## 应该看到

- 注入行是 `input.received`（`source=inbox`、`kind=system_notice`、`wake=false`），
  来源键 `hook:banner:{执行编号}:{读入点}`；它与同一边界的其他读入行同一次提交，
  在 `step.started` 之前（C-03、IB-04）。
- 执行开始（`exec_start`）与第一个步边界（`step:0`）步号同为 0，来源键靠读入点区分，
  互不碰撞、各自生效。
- 崩在"注入已写、`run.started` 未提交"的窗口：事务未提交，什么都没发生；接手是
  新执行、重新调用，不会出现两条一样的公告。
- 模型第 1 步的输入里有公告正文；`quiet` 什么也没写，`pre_tool` 的 `guard` 在
  读入点一次都没被调用（`step_boundary` 不按工具名筛，HK-01）。
- 第 2 步两条消息按到达顺序进上下文：用户消息在前，注入行在后。
- 同一读入点崩溃接手重进：按来源键从收件箱或已提交的来源身份投影确认注入已有，跳过 `banner`（HK-10）。
- 最近压缩晚于最近读入时声明 `context_compacted: true`，之后的读入推进位置。Hook 备料、来源查重和接手续做的流水读取数为零。
- 时间线上这条注入不出卡片（`kind=system_notice` 的固定对应，D-02）。
- 第 3 步没有注入行，执行照常往下走，诊断里有超时这一笔；第 4 步这次执行以失败收尾，
  错误正文写明超时（HK-06）。
- 配置里给 `step_boundary` 处理者写 `matcher`、或把 `on_failure` 写成 `deny`，
  装载阶段就拒绝；缺少 `on_failure` 也拒绝（HK-01）。
