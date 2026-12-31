---
id: agent-snapshot-fields
title: The agent status snapshot gives the current stage, effective configuration, current device, context usage, call speed and the task list
proves: [SV-09, SV-13, V-19]
edge: [服务接口：模型请求失败、退避等待重试, 服务接口：重试时同一步已推过半截逐字输出, 服务接口：停止打断了正在逐字输出的模型, 服务接口：压缩上下文, 服务接口：产品发了一条带新模型、新权限的消息, 服务接口：产品的工作空间配置生效, 服务接口：多个工具并行执行, 服务接口：模型正在逐字输出, 服务接口：模型不流式、一次交回全部内容, 服务接口：退避等待中断线重连]
---

# The agent status snapshot gives the current stage, effective configuration, current device, context usage, call speed and the task list

English | [中文](agent-snapshot-fields.zh.md)

## Given

Reproduce with a real engine process plus a scripted model service.

The main agent `m` of session `s-as` is idle. The request configuration declares two devices
`d1` and `d2` and points `workspaces.active` at `ws-1`, which references `d1` — devices come only
from the request configuration, and the deployment configuration holds no device list
(CF-13, DV-01). The product's conversation interface opens the event stream `POST /sessions/updates/subscribe`
(body carrying `session_id` and `agent_id`); everything shown on the interface — "retrying",
"organising context", the current model and permission, the current device, context usage, call
speed and the task list — is taken only from the `agent` snapshot, never inferred from timeline
tool cards, requests it has sent itself or other fields.

## When

1. The `agent` snapshot at the start of the connection: `step: 0`, `stage: null`,
   `config_request_id: null`, `model: null`, `permission: null`, `context_usage: null`,
   `last_call: null`.
2. The product sends a message with request id `r-1`, whose configuration's `context` section
   has `window: 10000` and `trigger_ratio: 0.5`. After intake the `agent` snapshot has
   `config_request_id: r-1`; `model` is this configuration's `{id, name, provider}` (id keeps the
   product model identity as it is, `null` when not declared); `permission` is the permission
   summary `{preset, name, presence, attitude}`; the declared permission preset reference and
   permission display name are kept, and the display name takes no part in the permission
   computation; while the model is being requested `stage` is `null`, and `step` equals the `step`
   of this step's `live` fragments and timeline entries.
3. The first model request fails with a retryable error and the adapter suggests waiting 3
   seconds: no journal row is written, and the event stream receives `started` for `live`
   (`kind: model_retry_wait`, `key: "1"`), then one `update` per second with `remaining_s`
   counting down and `label` changing with it, and `ended` before the second attempt begins;
   `stage` stays `null` throughout. Disconnect and reconnect during the wait: once the next
   second's `update` arrives the countdown goes on displaying. The half-pushed `text` fragments
   of the first attempt carry `attempt: 1`; the second attempt's fragments carry `attempt: 2`,
   and the product discards the old group. Every fragment carries `stats` (`estimated: true`;
   the rate includes the initial wait from request dispatch, even on the first fragment), and no separate event is sent. On success the
   journal has exactly one `model.call` row: `outcome: completed`, `attempts: 2`, with one
   `retries` entry carrying the reason code and `retry_after_ms: 3000`; the timeline has only the
   second attempt's body card, `last_call` carries `first_token_ms`, `duration_ms`, the accurate
   `completion_tokens` and `tokens_per_s`; `context_usage` is
   `{used: prompt_tokens + completion_tokens, window: 10000, compact_at: 5000}`.
4. The model hands over `Write` and `Read` in one go: by K-15 the side-effecting call ends first,
   then the read-only call after it is executed. Read the status and the event stream while
   either tool is still executing: `stage` should be `{kind: tool, call_ids: [that call id]}`;
   after both have ended it is `null`. Separately hold back observation publishing so that
   dispatch and ending complete first, then resume publishing, and verify that the current
   snapshot is the ended state while the timeline still keeps the complete facts of that call.
5. The product submits a configuration while a model request is in progress, selecting `ws-2`.
   Before intake the `agent` snapshot still shows `ws-1`. From the next step, after the
   configuration is intaken, `workspace` gives `ws-2` and its current working directory, and
   `config_request_id` points at this product request.
6. The product sends a message with `r-2` that changes the model and re-declares `ws-1`: before
   intake `config_request_id` is still `r-1`; from the step that intakes it, it becomes `r-2`,
   `model` changes to the new model, `workspace` switches back to `ws-1`, and the window and
   threshold of `context_usage` are computed from the new configuration. The mock model hands
   back everything at once without streaming. `last_call.first_token_ms` is null. With 100
   output tokens in 5 seconds, `tokens_per_s` is 20, just as for a stream whose first
   fragment arrived after 4.9 seconds.
7. While the agent is idle the product sends a message carrying a compaction intent (a manual
   compaction, CP-10). While the compaction is in progress `stage` is `null`. This run ends
   with `compaction_done`, with no ordinary model call. The first `docs.agent` snapshot after a
   successful compaction and a reopened read both give `context_usage.used` with
   `basis: estimate`, taking the current request's system prefix, tool definitions, summary,
   retained original text and compaction-point reminder. `last_call` is unchanged. The next
   successful model call carrying complete usage recalibrates usage to `basis: usage`. When the
   compaction fails or is stopped, its outcome does not invalidate the existing measured
   baseline.
8. The product stops the run while the model is streaming verbatim output: the stop wind-down
   gathers the current step's half-finished output from the live document into one
   `model.call(interrupted)` row, committed together with this step's start and end rows and the
   run-end row. The timeline keeps the model's words as spoken, and the model context gains a
   `model_interrupted` reminder after that same answer. If the fragments collected were the
   second attempt's, `attempts` is 2, and `retries` is empty when live supplied no real failure
   detail. The `agent` snapshot becomes idle, `stage: null`, and the product discards this group
   of fragments.
9. Another message is sent, and this time the model is stopped before emitting a single
   character: the journal has no `model.call` for this (it is as if it was never asked), the
   timeline has no body card for it, and the model context gains no extra `assistant` message;
   this run ends as usual with `run.ended(interrupted)`, and the `agent` snapshot returns
   to idle.

## Then

- The `agent` snapshot carries `step`, `stage`, `config_request_id`, `device`, `context_usage`,
  `model`, `permission` and `last_call`; every value is folded by the engine from the journal
  or computed from the effective configuration (SV-09, V-19).
- `stage` is non-null only while a tool is executing; the retry countdown is pushed once per
  second through `live`'s `model_retry_wait`, `remaining_s` being computed by the engine; the
  `live` `text` / `thinking` / `tool_call` fragments carry this attempt's `attempt` and the
  estimated `stats` (SV-13).
- A commit that changes any field produces an observation hint; the snapshot is the read-only
  state at publishing or connection catch-up, and does not guarantee replaying every fleeting
  intermediate stage. While executing, the accurate call ids can be observed; with delayed
  publishing the snapshot converges to the latest state, and the timeline facts are still kept
  complete. A commit that changes no field is not pushed (SV-09, SV-03).
- The context total keeps the complete input and output usage given by the provider, including
  the system prompt, tool definitions and images actually sent; cache hits are not deducted
  from the input. User input, tool results, reminders and the half-finished output produced by
  a stop, added after a successful call, are estimated and accumulated per message; the
  successful answer itself and the step end are not accumulated again; a missing usage is not
  filled with zero, and a real zero is still a measured value. A successful compaction, a
  configuration that replaces the rendered input, or a change to the tool definitions
  invalidates the old baseline. Without a valid baseline it is estimated from the current
  request projection, and the notification and the reopened read of the same version return the
  same estimate. When the projection is unavailable: `used: null`, `basis: estimate`,
  `complete: false`. A new complete usage recalibrates.
- Recomputing the agent state view from the journal, `stage`, `last_call`, `context_used` and
  the incremental fold agree (V-19).

- Reopen after a measured call. The latest call and both totals agree with its recorded usage. A compaction-only Run preserves session totals and carries no model usage. Upgrading or restoring legacy history recovers measured totals for each ended Run without changing its recorded facts.

## Glossary

- **Current stage**: the `agent` snapshot's `stage`, whether the main loop is executing tools
  at this moment and which calls it is executing; derived by pairing dispatch rows with end
  rows (SV-09).
- **Effective configuration**: the request configuration in effect from the step that intakes
  it; `config_request_id` names which product request brought it (SV-09, CF-03).
- **Context usage**: the `agent` snapshot's `context_usage`: the complete usage baseline plus
  the estimate for later-added messages, the window size and the predicted compaction
  threshold (SV-09).
- **Call speed**: first-token latency, duration, output volume and output per second; while
  generating, the fragment's `stats` gives an estimate, and after the end the `agent`
  snapshot's `last_call` gives the accurate value (SV-13, SV-09).
