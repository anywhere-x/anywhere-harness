---
id: run-ended-notice
title: 执行失败或被停止后，下一次执行的模型先读到执行结束提醒
proves: [R-12]
edge: [地基：步数上限到顶（`stop_reason.kind=max_steps_reached`）, 地基：墙钟上限到顶（`stop_reason.kind=max_wall_s_reached`）, 地基：执行失败、拿得到异常, 地基：装配失败（没有开着的步）, 地基：执行失败但没有异常, 地基：用户停止执行, 地基：主代理停止子代理, 地基：内核交回被中断、执行权没丢（没有停止发起者）, 地基：执行正常完成, 地基：节点崩溃后接手续做]
---

# 执行失败或被停止后，下一次执行的模型先读到执行结束提醒

[English](run-ended-notice.md) | 中文

<a id="given"></a>

## 前提

一个主代理，配好会出错的模型、能正常回答的模型各一份；主代理能派遣子代理。

<a id="when"></a>

## 经过

1. 用户发第一条消息，模型调用抛出异常，这次执行失败。
2. 用户发第二条消息，这次执行正常完成。
3. 用户发第三条消息，执行中用户点停止。
4. 用户发第四条消息，配置让装配失败（缺模型配置），这次执行失败。
5. 一次执行失败了，但收尾方拿不到异常。
6. 主代理派遣一个子代理，子代理执行中主代理停止它。
7. 一次执行跑到一半节点崩溃，另一个节点接手续做完。
8. 一次执行里，内核交回"被中断"，但执行权没有丢，也没有人发起停止。

9. 执行分别达到步数上限、墙钟上限，收尾后读取下一次模型上下文。

<a id="then"></a>

## 应该看到

- 第 1 次执行的 `stop_reason` 为 `{kind: failed, text: "Failure reason: {reason}"}`，其中 `{reason}` 与 `model.call.reason` 的原文相同。提醒标题为 `Previous Run Failed`，正文为 `The previous run failed and did not complete. ` 后接 `stop_reason.text`。
- 第 2 次执行问模型时，模型上下文里这条提醒排在第一条消息之后、第二条消息之前。
- 第 2 次执行正常完成，它的执行结束行不带提醒，模型上下文没有多出一条。
- 第 3 次执行被停止，`stop_reason.kind` 为 `user_stopped`，提醒标题为 `Previous Run Interrupted`，正文为 `The previous run was stopped by the user.`。
- 第 4 次执行的提醒正文含装配失败的原因。
- 拿不到异常的那次失败，`stop_reason.text` 为 `No failure reason was recorded.`，提醒正文为 `The previous run failed and did not complete. No failure reason was recorded.`。
- 主代理停止子代理的 `stop_reason.kind` 为 `parent_stopped`。子代理的模型上下文收到 `The previous run was stopped by the parent agent.`，主代理收到既有的子代理结果。
- 接手续做的那次执行只有一条执行结束行；接手本身不留提醒。
- 没有停止发起者的那次意外取消按失败收尾，提醒使用失败文案。
- 两种预算到顶都以 `completed` 收尾，`stop_reason.kind` 分别为 `max_steps_reached` 和 `max_wall_s_reached`。上下文收到标题为 `Previous Run Truncated` 的提醒，正文为 `The previous run was truncated. ` 后接同一行的 `stop_reason.text`，后者明确达到步数或墙钟上限。
- 时间线的执行卡与以前一样，不因提醒多出卡片或字段。
- 清空模型上下文再从流水重算，提醒还在原来的位置。

<a id="glossary"></a>

## 术语表

- **执行结束提醒**：失败或被停止的执行结束行上带的那条给模型看的提醒（地基 R-12）。
