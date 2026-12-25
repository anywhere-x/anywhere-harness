---
id: hook-user-prompt
title: The step boundary hook recognises a user message — it can only append, and cannot rewrite or void
proves: [HK-02, HK-10]
edge: [工具与权限：执行开始那次 `step_boundary`, 工具与权限：钩子往返期间新到一条用户消息, 工具与权限：`step_boundary` 想改写或作废待读消息, 工具与权限：同步处理者没写 `on_failure`]
---

# The step boundary hook recognises a user message — it can only append, and cannot rewrite or void

English | [中文](hook-user-prompt.zh.md)

## Given

Session `s-72`, main agent `m`. The configured `hooks` array has one synchronous `step_boundary` handler `context`
(`on_failure: pass`): when the request's pending message list has `kind: message` it answers `inject`
(title "Project status", one paragraph of environment notes), otherwise `pass`. The product sends
a user message "Change this interface to streaming" through `/sessions/inputs/submit`, with product request id `req-7`. The model advances by script.

## When

1. The message first enters the inbox (IB-01); at this point the journal has no row of it yet.
2. Before the intake at run start the engine calls `step_boundary`: the payload's `phase` is `initial`,
   `pending_inputs` contains `kind: message`, `request_id: req-7`, the title and the body,
   and `context_compacted` is `false`.
   This call is anchored to the message that woke this run: the configuration used is the very one this intake will make effective (the exception of CF-03),
   and the run id is generated before the call, the same one later used by `run.started`.
3. `context` recognises from the list that this is a user message, and answers `inject` (title "Project status", that paragraph of notes):
   the injection row is **not committed separately**, but merged into the same transaction as `run.started` and the intake; the source key is
   `hook:context:{run id}:exec_start`.
4. The intake in the same transaction takes both rows away at once (the user message first, the injection row after, in arrival order), and in this same transaction
   writes them as two rows of `input.received`; so when the model is asked, the context has the user's sentence first, immediately followed by that environment note.

## Then

- The user message is intaken as is: its body, source key, configuration, compaction intent and whether it enters the model input are all unchanged by the hook
  (D-03, CF-02, CP-11); the injection row is placed after it (arrival order).
- The injection row is `input.received` (`source=inbox`, `kind=system_notice`, `wake=false`),
  with source key `hook:context:{run id}:exec_start`, and produces no timeline card; the write does no wake judgement (W-02) —
  it happens on the advancing path that already holds the execution right.
- A crash before this transaction: nothing happened; a crash after it: the run already exists, the takeover checks once by source key and skips,
  neither calling again nor injecting again.
- The pending list of the next intake point (the first step boundary, `phase` is `before_step`) is empty: `context` answers `pass`
  and does not inject. The two intake points each have their own event id and injection source key.
- A new user message arrives during the hook round trip: it is not in this list and is not read this time, and is left for the list of the next intake point.
- A handler wants to rewrite or void a pending message: it cannot; it can only append a system notice, and the pending message is intaken as is (D-03).
- A handler wants to answer a value such as `deny`: an invalid response is handled as a failure, and let through per `on_failure: pass` —
  the user message is intaken as usual, only without injection; a note is left in diagnostics (HK-06).
- When a handler declaration lacks `on_failure`, configuration validation rejects it (HK-01).
