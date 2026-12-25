---
id: journal-order-and-fields
title: 流水的先后与字段：嵌套背景、读入时序、用量、分页游标
proves: [CP-09, T-03, T-06, T-07, M-05, V-16, HK-09, BL-12, BL-22]
edge: []
---

# 流水的先后与字段：嵌套背景、读入时序、用量、分页游标

[English](journal-order-and-fields.md) | 中文

<a id="given"></a>

## 前提

引擎按单机形态跑：mock 模型（真实 HTTP）、本地设备、SQLite。产品经入口
建会话、发消息；主代理派遣一个继承背景的子代理、开一次收件箱等待、
触发一次压缩与一次钩子超时。

<a id="when"></a>

## 经过

1. 主代理以继承背景方式派遣子代理：背景作为 `session.created` 的 `messages`
   字段与该行同一事务写入，先于派给它的任务；其他代理的 `session.created`
   不带 `messages`（T-03）。
2. 执行开始：读入写 `input.received`（步号为 0，C-10），然后才是第一条
   `step.started`——读入永远在它所在步的开始行之前（T-06）。
3. 工具源在这一批读入后、第一条 `step.started` 前写 `tools.resolved`；
   中途换配置时，新的 `tools.resolved` 落在生效的那条 `input.received`
   之后、下一条 `step.started` 之前（T-07）。
4. 模型回答：`AssistantMessage` 带 `usage`（prompt/completion/total/cached/
   cache_creation）、`model`、`finished_reason`、`latency_ms`、`ttft_ms`、
   `throughput_tps`（M-05）。
5. 代理开 `WaitMailbox`：参数 `wait_for`（≤20 字，展示用）在 `timeout_ms`
   （必填，5 秒到 15 分钟）之前；要不要真的挂起由 Runtime 判（A-07），
   工具不做检查——跳过时交回 `status = "skipped"`（BL-12、BL-22）。
6. 同步钩子配了极短 `timeout_s`：往返超时按 `on_failure` 处置，延迟计入
   它所在的位置，不持有提交（HK-09）。
7. 压缩进行中代理被停止：恰好一行 `context.compaction(interrupted)`，
   不带切点与摘要，主动压缩的意图照常消费（`intent_through`）（CP-09）。
8. 产品翻时间线：游标是执行卡坐标 `(行号, 行内序号)`，向前翻读坐标更早的
   执行卡与条目，`has_more` 与下一页游标由接入层编码（V-16）。

<a id="then"></a>

## 应该看到

- 子代理背景只在 `session.created.messages`，且与该行同事务、先于任务（T-03）。
- `input.received` 的步号是上一步的（执行开始批为 0），位置在所属步的
  `step.started` 之前（T-06、C-10）。
- `tools.resolved` 夹在生效读入与下一条 `step.started` 之间（T-07）。
- 每条 `AssistantMessage` 的用量与耗散字段齐全（M-05）。
- `WaitMailbox` 参数形状与跳过语义如约束所述，工具不越权判定（BL-12、BL-22）。
- 钩子超时走 `on_failure`，往返时长计入所在位置（HK-09）。
- 停止打断压缩只记一行 interrupted，意图消费口径区分"停止"与"崩溃"（CP-09）。
- 时间线按执行分页，游标前进方向单调（V-16）。
