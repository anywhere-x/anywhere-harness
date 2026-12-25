---
id: hook-step-injection
title: The step boundary hook - injection goes through the inbox and is visible in this step, and failure follows the declared disposition
proves: [HK-01, HK-02, HK-06, HK-10, V-26]
edge: [工具与权限：`step_boundary` 处理者写了 `matcher`, 工具与权限：`step_boundary` 处理者把 `on_failure` 写成 `deny`, 工具与权限：同步处理者没写 `on_failure`, 工具与权限：执行开始那次 `step_boundary`, 工具与权限：崩在"注入已写、`run.started` 未提交", 工具与权限：执行开始与第一个步边界步号同为 0, 工具与权限：`step_boundary` 答 `inject`, 工具与权限：两个 `step_boundary` 处理者都答 `inject`, 工具与权限：同一读入点崩溃接手重进, 工具与权限：`step_boundary` 钩子超时，声明的 `on_failure` 是 `pass`, 工具与权限：`step_boundary` 钩子超时，声明的 `on_failure` 是 `fail`, 工具与权限：`step_boundary` 钩子想唤醒或写工具状态, 工具与权限：`step_boundary` 注入的内容想让上一步看到]
---

# The step boundary hook - injection goes through the inbox and is visible in this step, and failure follows the declared disposition

English | [中文](hook-step-injection.zh.md)

## Given

Session `s-71` is set up, with main agent `m`. The effective configuration's `hooks` array has two synchronous `step_boundary` handlers:
`banner` (`on_failure: pass`, answering `inject` at the boundaries of steps 1 and 2, carrying the title "Operations notice" and a body)
and `quiet` (answering `pass`). The product also configures a `pre_tool` handler `guard`, to confirm that
`step_boundary` does not filter by tool name. The model advances by script.

## When

1. Before the intake at the run start, the engine first calls the `step_boundary` handlers (concurrently): the request carries `event`, `event_id`, `session_id`, `agent_id` and `payload`. The payload declares
   `phase: initial`, the product message that started the run (`request_id`, `kind: message`, title and body)
   and `context_compacted: false`.
   The configuration is the one the initiating message brought — the agent receives the notice on its first run too.
2. `banner` answers `inject`: the engine **merges the injection row into the same transaction as `run.started` and the intake** —
   message kind "system notice", title "Operations notice", body being that passage, no wake, source key
   `hook:banner:{run number}:exec_start`. `quiet` answers `pass` and writes nothing.
3. This intake reads the pending messages and the injection row together, in arrival order, as `input.received`, so when the model
   is asked at step 1, the input has the user message first, immediately followed by this notice.
4. Before step 2 (intake point `step:1`), there is another early-arriving user message in the inbox: the intake proceeds in arrival order —
   the user message first and `banner`'s injection row this time after it, and both enter this step's context.
5. Before step 3 `banner` times out (the declared `on_failure` is `pass`): this step injects nothing,
   the failure reason goes into diagnostics, and execution continues.
6. Switch to another configuration: `banner`'s `on_failure` becomes `fail`, and it times out again before step 4:
   this run winds down as failed, and the error body carries the failure reason.
7. Another run compacts successfully between two intake points. Observe the `context_compacted` sent to the Hook at the two intake points that follow.

## Then

- The injection row is `input.received` (`source=inbox`, `kind=system_notice`, `wake=false`),
  with source key `hook:banner:{run number}:{intake point}`; it commits together with the other intake rows of the same boundary,
  before `step.started` (C-03, IB-04).
- The run start (`exec_start`) and the first step boundary (`step:0`) have the same step number 0; the source key is told apart by the intake point,
  and the two do not collide and each takes effect.
- Crashing in the window "the injection is written, `run.started` not yet committed": the transaction is not committed and nothing has happened; the takeover is
  a new run and calls again, and two identical notices do not appear.
- The model's input at step 1 has the notice body; `quiet` wrote nothing, and `pre_tool`'s `guard` was
  not called once at any intake point (`step_boundary` does not filter by tool name, HK-01).
- The two messages of step 2 enter the context in arrival order: the user message first and the injection row after it.
- A crash at the same intake point, taken over and re-entered: the injection is confirmed present by source key from the inbox or the committed source identity projection, and `banner` is skipped (HK-10).
- When the most recent compaction is later than the most recent intake, `context_compacted: true` is declared, followed by the intake advancing position. The number of journal reads for Hook preparation, source de-duplication and takeover continuation is zero.
- This injection produces no card on the timeline (the fixed mapping of `kind=system_notice`, D-02).
- Step 3 has no injection row and execution goes on as usual, with the timeout on record in diagnostics; at step 4 this run winds down as failed,
  and the error body states the timeout (HK-06).
- Writing `matcher` for a `step_boundary` handler in the configuration, or writing `on_failure` as `deny`,
  is rejected at the loading stage; a missing `on_failure` is likewise rejected (HK-01).
