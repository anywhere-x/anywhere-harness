---
id: inbox-handover-to-timeline
title: 消息从收件箱交接进时间线：未读、读入换卡与机器投递
proves: [SV-07, SV-08, IB-02, IB-04, V-20, V-23, CF-30]
edge: [服务接口：代理正在执行时产品又发了一条消息, 服务接口：收件箱写入所在的事务回滚, 服务接口：同一个请求编号重发、内容一致, 服务接口：子代理结果投进主代理收件箱, 服务接口：执行由子代理结果等机器投递唤醒]
---

# 消息从收件箱交接进时间线：未读、读入换卡与机器投递

[English](inbox-handover-to-timeline.md) | 中文

<a id="given"></a>

## 前提

会话 `s-ib` 的主代理 `m` 空闲。产品在对话界面上发消息，每个请求带一个请求编号；
界面只调两个接口——打开时读一次历史接口，之后只收事件流；自己不放任何消息内容，
不在本地推断“运行中”，也不回读历史接口。

<a id="when"></a>

## 经过

1. 产品带请求编号 `r-2` 发一条用户消息“先查一下”：收件箱写入提交后收到一个 `docs`，
   只带 `inbox`，`items` 里有这条消息（`request_id: r-2`，类别 `user_message`）。界面把它
   显示为“未读”。
2. 执行开始，同一次提交读入 `r-2`：收到一个 `docs`，同时带不含 `r-2` 的 `inbox`、
   `status: running` 的 `agent`，以及时间线上的新执行卡（`trigger: {kind: user_message,
   request_id: r-2}`）与 `request_id: r-2` 的输入卡。界面在一次更新里把“未读”那条原地
   换成输入卡，下方出现执行卡，从 `started_at` 起计工作时长。
3. 执行途中产品又发 `r-3`“再补一句”：收到带 `r-3` 的 `inbox`，界面显示在执行卡底部。
   同一个请求编号、同样内容再发一次：返回“已送到”，不再推 `docs`。下一个步边界读入后，
   一个 `docs` 同时带不含 `r-3` 的 `inbox` 与执行卡里的 `r-3` 输入卡，位置不跳。
4. 子代理向主代理发送中途汇报（`subagent_message`）并在结案后交回子代理结果（`subagent_result`）唤醒主代理的下一次执行：
   在父代理公开未读收件箱快照（`docs.inbox` / `queued_inputs`）里，两者均保留信封元数据（`kind`、`request_id`、`origin` 等）：`subagent_message` 原样发布投递的标题与正文，`subagent_result` 同样原样发布投递的正文、`title` 为本轮任务标题。
   读入后，执行卡的 `trigger` 为 `{kind: subagent_result, request_id: 投递编号}`；时间线出的是收件箱消息卡（`kind: inbox.message`，载荷 `{kind, source: inbox, title, content, request_id: 投递编号, origin?}`），不是用户消息卡：`subagent_message` 的 `title`/`content` 是投递的标题与正文原样，与未读时一致；`subagent_result` 的 `content` 同样是投递的正文原样、`title` 为本轮任务标题。父模型内部上下文照常收到原始标题与正文，用户则从子代理目录 `result_preview` 与子代理详情查看子代理时间线上已按 CF-30 脱敏的输出。
5. 收件箱写入所在的事务回滚：不推 `docs`，版本号不变。

<a id="then"></a>

## 应该看到

- 读入一条消息的那次提交里，收件箱变化与输入卡在同一个 `docs` 里（SV-07、IB-04）。
- 来自产品请求的用户消息卡带 `request_id`、不带 `config`；机器投递出的是收件箱消息卡，
  载荷为 `{kind, source, title, content, request_id}`，`request_id` 为投递编号，没有 `messages` 列表（SV-08、V-23、IB-02、IB-04）。
- 父代理公开面（`queued_inputs`、`docs.inbox` 与父时间线 `inbox.message` 卡片）保留信封元数据：`subagent_message` 与 `subagent_result` 都原样发布投递的标题与正文（它们是子代理交给主代理的消息，不施加任何一方的 `model_output_redaction`），`subagent_result` 的 `title` 为本轮任务标题（`background_process` 仍保留经 CF-29 脱敏的标题与正文）；父模型内部上下文接收的正是同一份原文，用户从子代理目录 `result_preview` 与子代理详情查看子代理时间线上脱敏后的输出（V-23、SV-07、SV-08、CF-30）。
- 产品按 `request_id` 把收件箱里的未读条目和时间线上的用户消息卡认作同一条消息，
  不按正文比对（SV-08）。
- 收件箱写入或读入的事务推高收件箱快照的版本号；事务回滚就不推 `docs`、版本号不变
  （V-20）。

<a id="glossary"></a>

## 术语表

- **文档变化事件**：事件流上的 `docs`，一次提交改了的条目与快照，内容随事件推来（SV-03）。
- **版本号**：每个代理一个，改动它对外文档的事务里加一；每份快照、每个条目记下改动它
  那次的值（V-20）。
- **请求编号**：产品发消息时给的 `request_id`；产品按它把未读条目与时间线上的
  用户卡认作同一条消息（SV-08）。
