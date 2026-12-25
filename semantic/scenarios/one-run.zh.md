---
id: one-run
title: 一次执行：从用户消息到执行结束
proves: [AG-01, AG-02, C-03, C-05, IB-04, IB-11, K-10, M-03, R-01, R-03, T-07, T-24, TS-03]
edge: [地基：执行开始前，唤起它的消息被撤回]
---

# 一次执行：从用户消息到执行结束

[English](one-run.md) | 中文

<a id="given"></a>

## 前提

会话 `s-42` 已建好，主代理编号 `m`。配置里有一个工具源带着静态工具 `Read`。首次模型调用前写 `tools.resolved`（`initial`），来源集合允许为空。

<a id="when"></a>

## 经过

1. 产品带请求编号 `R-1` 把一条用户消息写进主代理收件箱，带标题「看日志」，可唤醒。
2. 推进者抢到租约，执行开始：同一事务里读入收件箱、写 `run.started`。执行标题取这条消息的标题。
3. 执行开始后的工具源准备写出 `tools.resolved`。下一笔就是步边界时，它与步边界注入行同一事务，排在注入行之前。第一步：步边界之后进入 `step.started`，模型调用 `Read`。`Read` 有外部副作用。裁决放行后，`step.started`、`model.call` 与 `tool.dispatched` 同一次提交，然后才把读取交给设备。工具做完，`tool.ended`（带 `ToolMessage`）记入待随行缓冲，步收尾把它与 `step.ended` 合为一次提交。
4. 第二步：模型给出最终回答，没有工具调用。结束关不要求继续。缓冲中的 `step.started` 与 `model.call`，连同 `step.ended` 和 `run.ended`，按发生顺序合为一次终局提交。收尾不检查或读入收件箱。

<a id="then"></a>

## 应该看到

- 流水行的先后是：`run.started` 与 `input.received` 同一次提交；`tools.resolved` 与紧随的步边界注入行同一次提交，`tools.resolved` 在前；第一步的 `step.started`、`model.call`、`tool.dispatched` 同一次提交；`tool.ended` 与 `step.ended` 同一次提交；第二步的 `step.started`、`model.call`、`step.ended`、`run.ended` 同一次终局提交。
- 每个调用编号恰好一条 `ToolMessage`（M-03）。
- `view_agent` 里这个代理回到空闲，最后一次执行的标题是「看日志」，结局 completed。
- 执行开始前撤回消息的边角：撤回先提交时读入删不到这一行，执行不开始、不写 `run.started`，释放租约（IB-06）。
