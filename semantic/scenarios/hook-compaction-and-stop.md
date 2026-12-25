---
id: hook-compaction-and-stop
title: The pre-compaction and ending-gate hooks — can add content, can say no where ending is possible, cannot stop hard limits
proves: [HK-12, HK-14]
edge: [工具与权限：`pre_compact` 想叫停这次压缩, 工具与权限：压缩失败或被停止打断, 工具与权限：压缩刚做完, 工具与权限：硬上限到顶时的结束, 工具与权限：收件箱里还有未读消息, 工具与权限：`stop` 连续否决结束, 工具与权限：不可否决的结束发生, 工具与权限：`stop` 钩子超时，声明的 `on_failure` 是 `pass`, 工具与权限：崩在摘要调用中间、接手重压]
---

# The pre-compaction and ending-gate hooks — can add content, can say no where ending is possible, cannot stop hard limits

English | [中文](hook-compaction-and-stop.zh.md)

## Given

Session `s-73`, main agent `m`, `budget.max_steps` set to 6. Three handlers in the configuration:
`digest` (`pre_compact`, answers `inject`, one paragraph of body),
`after` (`step_boundary`, answers `inject` when `context_compacted` is `true`, title "Compaction done"),
`gate` (`stop`, answers `veto`, body "The tests have not run yet; run the tests first").
The model advances by script: a predicted-threshold compaction is triggered after step 3 ends.

## When

1. After step 3 ends, the Runtime judges that the next prediction exceeds the threshold and goes to compaction (CP-01). Before the compaction call the engine calls
   `pre_compact`; the request carries `event_id`, the payload declares `trigger: threshold`, and `digest` answers `inject`, optionally with a diagnostic title.
2. The engine appends this paragraph to this compaction's summary prompt, and records the handler id and the text into
   `hook_notes` of `context.compaction`; the compaction goes ahead and is not stopped.
3. After the compaction commits the engine returns to `before_model` and calls `step_boundary`: the intake point is `step:3` (the step number takes
   the previous step, C-10), and the request's `context_compacted` is `true`; `after` answers `inject`, and the engine writes an inbox row on the spot
   (system notice, no wake, source key `hook:after:{run id}:step:3`).
4. This intake takes that row away, and the model sees "Compaction done".
5. In step 4 the model gives a final answer and the ending gate starts: this ending can be vetoed and this run contains at least one step; at this moment there is still a newly arrived unread message in the inbox, which neither vetoes the ending nor makes the hook be skipped.
   The engine calls `stop` as usual, the payload carrying `last_assistant_text`; `gate` answers `veto`
   (body "The tests have not run yet; run the tests first"). The engine writes this sentence as an inbox row (system notice, title fixed as
   "Ending vetoed", no wake, source key `hook:gate:{run id}:4`), and handles it as "do not end".
6. In step 5 the new message and this reason to continue are intaken at an ordinary step boundary, and the model goes on working; in step 5 it again gives a final answer, and `stop` again answers `veto`
   (source key `hook:gate:{run id}:5`; the step number has changed, so this is a new row).
7. At the start of step 6 the row written by the step-5 veto is intaken, and the model goes on working; after step 6 `max_steps` is reached:
   this ending cannot be vetoed, and the engine **does not call** `stop`, ending directly (both veto rows have already been read away, and no injection row is left behind).

## Then

- A pre-compaction answer with a title is handled as a normal injection, and the redacted title is read by diagnostics only.
- The `pre_compact` injection appears only in the summary prompt and in `context.compaction.hook_notes`:
  neither the inbox nor the context has a separate message; the compaction is not stopped (CP-01 unchanged).
- The `hook_notes` of the compaction row are likewise carried when the compaction fails (CP-06) or is interrupted by a stop (CP-09) —
  the notes already took part in this summary request, and whatever the outcome, that is fact; when a crash is taken over and the compaction redone, `event_id` is unchanged,
  and the product recognises the retry by it.
- The post-compaction injection goes through `step_boundary` (`context_compacted: true`, internal intake point `step:{n}`),
  with no separate timing; `kind=system_notice`, and no card.
- When the latest assistant reply has no body, `stop` takes the content of the most recent assistant message that has a body. When there is no usable body, `last_assistant_text` is `null`.
- When the inbox is non-empty `stop` is still called; the reason the current run continues is the hook's explicit `veto`, not the unread message itself. If the hook releases, the current run ends, and the unread messages are left to the layer above to handle per the wake rules.
- A `veto` of `stop` only wrote an inbox row and changed nothing about "continue at the next step": the title is fixed as "Ending vetoed"
  (the product does not declare the title); the same veto takes effect only once on the same step number (when the source key already exists it is neither called nor written again).
- Consecutive vetoes drag the run to step 6: the first two vetoes are both cases of `stop` being called and answering, and the ending when the limit is reached
  does not call `stop` (K-14, HK-14). The run ends as COMPLETED, not as a failure.
- If after the step-5 veto the wall clock runs out first (before step 6 has read that row): what happens is a non-vetoable ending, and the engine
  deletes this run's unread injection rows in the same transaction — that veto row included. The previous round's request to continue should not be read by the next round's run
  as a new instruction.
- For the call where `gate` times out with `pass` declared: the ending is released, the failure reason goes into diagnostics, and the run winds down as usual.
