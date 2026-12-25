# Kernel

English | [中文](kernel.zh.md)

This chapter belongs to the [foundation spec](./README.md). For how constraints are written and numbered, see the spec overview.

## Kernel

### Interface

```text
run_steps(ctx, model, tools, hooks) -> Result

hooks: pre_step · compact · before_model · before_tool_batch · stop_before · record
Result.kind: COMPLETED | SUSPENDED | INTERRUPTED | FAILED
Result 字段: context（本次新增的消息）· usage · awaiting（SUSPENDED）· unfinished（INTERRUPTED）· error（FAILED）
过程事件（经 hooks.record 交给 Runtime）: StepStarted · StepEnded
```

- **K-01** Kernel code may reference the standard library only.
- **K-02** The kernel MUST NOT hold any state between calls; the context is passed in completely from outside.
- **K-03** The kernel does not know "run": `run.*` rows are written by the Runtime; one run may contain several `run_steps` calls.
- **K-04** The kernel does not know tool sources: it receives only the merged tool manifest and one tool socket; the model socket and the tool manifest are given by the Runtime at every step (R-08), and the kernel MUST NOT cache them across steps.
- **K-05** The kernel reports only step boundaries: step start and step end are handed to the Runtime through `hooks.record`, and the kernel waits for `record` to finish before continuing and MUST NOT lose or skip one; an error in `record` is handled as a hook error, and the kernel returns FAILED. The start and end of models and tools happen in the sockets and are recorded by the sockets themselves (R-02, R-03); the kernel does not relay them again.
- **K-06** A node crash leaves no final result; takeover depends only on the journal and the views.

### Main loop

```text
async def run_steps(ctx, model, tools, hooks) -> Result:
    await finish_open_step(ctx, tools)              # 上次挂起的那一步：先把剩下的工具做完
    while True:
        action = await hooks.pre_step(ctx)          # NORMAL / COMPACT / STOP
        if action is COMPACT: await hooks.compact(ctx); continue
        if action is STOP:
            if await end_gate(action.stop): return Result(COMPLETED, ctx)
            continue
        await hooks.before_model(ctx)               # 读入收件箱
        await hooks.record(StepStarted)
        reply = await model.call(ctx)               # 失败 → Result(FAILED)
        ctx.append(reply)
        if not reply.tool_calls:
            stop = Stop(model_completed, vetoable=not over_limit())
            if await end_gate(stop): await hooks.record(StepEnded); return Result(COMPLETED, ctx)
            await hooks.record(StepEnded); continue
        calls = await hooks.before_tool_batch(reply.tool_calls)
        awaiting = []
        for call in unsafe(calls): settle(call, await tools.execute(call))
        async for call, r in as_completed(safe(calls), tools.execute): settle(call, r)
        if awaiting: return Result(SUSPENDED, ctx, awaiting)
        await hooks.record(StepEnded)
        if over_limit(): return Result(COMPLETED, ctx)
    # 任意位置被打断 → Result(INTERRUPTED, ctx, unfinished)；钩子出错 → Result(FAILED)

async def end_gate(stop) -> bool:
    if not stop.vetoable: return True
    if await hooks.stop_before(ctx): return False   # 钩子出错按“停”
    return True
```

- **K-10** One step = asking the model once + executing all the tools it asks for this time. When taking over an open step that already has a complete model answer, after finishing the unfinished calls the original step is ended first, and the next model call MUST start from a regular new step boundary; if the current step has already given a final answer with no tool call, that answer goes through the ending gate, without guessing the current step from historical assistant messages. An unfinished model attempt is still asked again within the original logical step, opening no extra step.
- **K-11** `pre_step` MUST be called before every step begins; compaction is the Runtime's decision, and the kernel only leaves an opening at the top of the loop.
- **K-12** `before_model` MUST be called before the model call of every step to intake the inbox (IB-04).
- **K-13** When the kernel wants to end (the model gives a final answer with no tool call, or `pre_step` says stop), it MUST first pass the ending gate: only an explicit `stop_before` request to continue vetoes this vetoable ending. The ending gate MUST NOT check or intake the inbox; unread messages by themselves MUST NOT veto an ending, trigger the next step of the current run, or make a run started only for maintenance enter the model loop. Unread messages stay in the inbox, and the upper-layer advancer or patrol decides whether to start the next run per W-02, W-03 and D-07; a non-waking message cannot start a run on its own merely by being unread. The intake at run start and at ordinary step boundaries proceeds as usual (IB-04, K-12); the step after an explicit veto also intakes as usual. An error in `stop_before` is handled as "stop" and leaves an error signal, and MUST NOT be handled silently: if a broken hook were handled as continue, every step would waste one more model ask, running all the way to the hard limit (K-14). The ending gate can return three outcomes: end, do not end, **fail** — when the product synchronous hook in `stop_before` requires interruption per its declared `on_failure: fail` (tools and permissions spec HK-14), the ending gate winds the run down as FAILED, the same treatment as a Runtime hook error (K-05); a fault of the engine itself is still handled as "stop".
- **K-14** The hard limit (step count, wall-clock budget cap) MUST NOT be vetoed by the ending gate. When the final answer arrives, the Runtime likewise re-verifies against the persistent budget facts: if the cap is reached, the ending the kernel proposed is changed to a non-vetoable budget ending, without calling the product `stop` hook; the kernel does not read the database. The step-count criterion is `view_agent.step` (the current step number folded by V-19), not an in-memory counter: takeover continuing, approval resumption and overflow re-asking all read the same fact, so none under-counts. A capped run is wound down as `completed` (not `failed`: the model made no error, this run merely used up the budget the configuration gave), but **why it ended MUST be stated** — `max_steps_reached` / `max_wall_s_reached` is written on `run.ended.stop_reason.kind` (`text` gives human-readable words, R-05), and the `run_truncated` reminder is carried into the model context per R-12: the capped run's task is mostly unfinished, and only by reading this reminder on the next turn does the model know to carry on.
- **K-15** Tools first pass through `before_tool_batch` (which may filter and rewrite; a filtered-out one has its result recorded directly); the rest are grouped by the tool declaration (DC-04): those with side effects execute one by one in declared order, and those safe to run concurrently are dispatched together.
- **K-16** Tool results sent to the model MUST be arranged in declared order, independent of completion order; the sorting is done uniformly by the model socket's common layer (M-04), and the views store them in completion order.
- **K-17** When the tool socket returns Suspended (approval or wait), this step does not end and the kernel returns SUSPENDED; on the next call, `finish_open_step` first completes the rest of this step's tools.
- **K-18** The kernel has no "context overflow" branch: when the model reports overflow, the kernel returns FAILED and the Runtime handles it (R-05).
- **K-19** The kernel produces and relays no live output: the model's verbatim output and live tool output are produced by the Runtime's sockets (R-09); the kernel receives only the complete model answer and tool results.

## Kernel messages

| Kernel message | Source | Provider role |
|---|---|---|
| `SystemMessage` | System prompt + product instructions (from configuration) | `system` |
| `UserMessage` | User input | `user` |
| `SystemReminder` | Information injected by the engine mid-run (subagent results, background-process outcomes, tool source unavailable, inherited-background boundary, ……) | `user`, wrapped in `<system-reminder kind="…" title="…">` (M-07) |
| `SummaryInfo` | The summary after compaction, replacing the history before the cut point | `user`, wrapped in `<summary-info covered_until="…">` (M-08) |
| `AssistantMessage` | Text + reasoning + tool calls | `assistant` |
| `ToolMessage` | Tool result (paired by call id) | `tool` |

- **M-01** The kernel message vocabulary is closed at 6 kinds; a 7th MUST raise an error. There is no developer message.
- **M-02** The journal, the views and the kernel use only kernel messages; provider roles appear only in the model socket's adapter.
- **M-03** Every tool call id that has entered a committed `model.call` message ends with exactly one `ToolMessage`, and one is filled in even when interrupted; by `step.ended` the pairing of what this step has written into messages MUST be complete. When stopped after the model has answered completely but before landing, undispatched tool calls do not enter the `model.call` message, no `tool.ended` is written, and no `ToolMessage` is filled in for them (S-05, C-05). When a proposal in a committed `model.call` has not yet been dispatched, the stop wind-down still fills in `tool.ended(interrupted · not_started)` and the corresponding `ToolMessage`. When the model hands back a call id that has already been used in another answer, the model socket gives this call an unused id before writing `model.call`; the assistant message in the journal, the dispatch and the outcome all use this new id. An id that does not collide keeps the original value the model gave.
- **M-04** Before calling the provider adapter, the model socket's common layer reorders the run of tool messages after each assistant message into the declared order of the tool calls in that assistant message; provider adapters MUST NOT reorder each on their own.
- **M-05** `AssistantMessage` MUST carry the elapsed time and usage of this model call: `usage` (prompt / completion / total / cached / cache_creation token counts), `model`, `finished_reason`, `latency_ms` (call start to end), `ttft_ms` (call start to the first output delta), `throughput_tps` (output token count divided by generation duration, excluding the wait for the first token), `reasoning_ms` / `content_ms` / `tool_ms` (the time span from first to last delta of each of the reasoning, body and tool-call sections, 0 when that section is absent). The fields are filled in by the model socket while accumulating the response, and the kernel does not rewrite them; `0` means not recorded and takes no part in display. A run's usage is the sum of the `usage` of each `model.call`.

- **M-06** Media data in messages has only one form: `Attachment` (a device file reference — device_id, path, mime_type, filename, size; may carry a producer-declared, size-based tokens_estimated, default null for unknown). `UserMessage` and `ToolMessage` may carry an `attachments` list; base64 / raw bytes **never enter the message body, never land in the journal** — a user message's images are materialised onto the device at the boundary (after writing to disk only a path reference is stored, SK-11), and a tool reading an image writes a device media file and returns an attachment reference (TL-13). When the model socket projects, it filters by the current effective configuration's `model.input_types` (fnmatch pattern matching): allowed media enters the provider content blocks (such as OpenAI's `image_url` data URI), and disallowed media is **not silently dropped** — it degrades to a notice text block (the model can see "this attachment exists, and why it did not come in").

- **M-07** When a `SystemReminder` is given to the model it MUST have an independent identity: the body is wrapped in the engine's standard reminder tag, with attributes stating the message kind and title — `<system-reminder kind="subagent_result" title="任务标题" agent_id="c-1">结果正文</system-reminder>`. The source is taken only from the producer-declared `payload.origin`: subagent messages and results export `agent_id`; background processes export `process_id/device_id/call_id/outcome`; when not declared nothing is guessed, other payloads export no attributes, and MUST NOT override `kind/title/by/occurred_at`. All attributes are uniformly escaped through `reminder_text`. No other explanation is appended outside the tag, and inside the tag is this reminder's original text after XML body escaping, the source body staying unchanged. This is the same family as the tags that the stop wind-down wraps around an interrupted tool result or model output (S-05: `kind` + `by`). The model can therefore mechanically tell apart "a reminder the engine relays on someone's behalf" and "what the user said": subagent results, background-process outcomes and step-boundary injections MUST NOT reach the model as bare user text. The tag text is given by one construction site only (`reminder_text` of the kernel message contract, with the provider common layer's `reminder_wire_text` taking its kind and title), shared by the three adapters, none assembling its own; the wire position of a standalone reminder message is fixed at the user slot, staying at the place in the conversation where it arrived; appended reminders of an owning message sit alongside the original text per M-09 (PV-04, Q-0036).

- **M-08** When `SummaryInfo` is given to the model it likewise has an independent identity: the content is wrapped in `<summary-info covered_until="…">fixed lead-in\n\nsummary body</summary-info>` (`covered_until` records the cut point's row number; entries from the cut point on within the same row keep their original text, see CP-04; the attribute is omitted when there is none), constructed in one place by the kernel message contract's `summary_text`. Inside the tag comes first the engine's fixed lead-in, then the model-generated summary body: it tells the agent directly that what follows is a recollection of earlier experience, that things that have happened have been organised into a summary; that this summary only covers the earlier part, that after reading it it should continue reading the following messages in order, that new progress, requirements or changes supplement or update the information, and that it should judge the current situation together with the following messages and carry on from the progress already made. The lead-in does not depend on the summary model to generate; it is added only when sending to the model, is not written back into `SummaryInfo.content`, and repeated projection or serialisation does not accumulate lead-ins; lead-in and body are uniformly escaped for XML structural characters, and no explanation is appended outside the tag. The three protocols share this wrapping and lead-in, with the wire position always the user slot, staying at the place in the conversation where it arrived (PV-04); this opening lead-in and the reminder CP-18 leaves at the place where compaction happened are each kept. The model can therefore tell earlier history from later messages, and the product will not draw the summary as user input.

- **M-09** The source boundary given to the model MUST be decided by the original message type: all `UserMessage` (including messages the main agent sends a subagent) are wrapped in `<user>…</user>`; the text of a `ToolMessage`, and image messages split out by the protocol, are wrapped in `<tool-result>…</tool-result>`. User and tool bodies go into the wrapper verbatim, allowed to contain same-named tags and arbitrary literal entities, and the same applies when images are present. The product decides how the submitted body is encoded (SK-03). Attribute values the engine itself generates are still serialised by XML rules. The tool-result structure of the model protocol carries the call ownership. The engine does not parse tags already present in a body, and does not infer the original message source backwards from the protocol role. An explanation the engine appends to a `ToolMessage` or `AssistantMessage` MUST be saved as a separate `system_reminders` array (elements being `SystemReminder`), and only the model projection formats them as parallel `<system-reminder>` tags. Tools, MCP and user original text cannot declare or forge this field; the producer's structured message and serialisation are the sole authority.

- **M-10** The four existing XML wrappers MUST carry time: `user.received_at` is the server's first successful insertion time (IB-02), and historical user messages keep the valid original timestamp, missing or 0 being unknown; `tool-result.ended_at` is the tool result's record time, `system-reminder.occurred_at` is the record time of the event the reminder belongs to, and `summary-info.generated_at` is the summary's completion time. All are uniformly formatted as a readable time in the host machine's local timezone, `YYYY-MM-DD HH:mm:ss` (for example `2026-11-09 16:29:53`), accurate to the second, with no `T`, milliseconds or timezone suffix. Message times are still saved as epoch seconds; formatting happens only when the Provider assembles the context, taking the local timezone of the host the engine process runs on, reading neither the device's declared timezone nor inferring one from the request; consistency between the host timezone and the device timezone is guaranteed by the business side, and the engine does not verify it. Comparison, ordering and elapsed time all use the raw epoch seconds, never the display string. A user message keeps the timestamp written by its insertion fact (the historical valid value kept as-is, missing or 0 being unknown); other message times are given their message timestamp from the journal's occurred_at under the same folding rule, and a reliable inherited original time is kept; unknown is written as unknown, and pretending to be history with the current clock is forbidden. ToolMessage's nullable duration_ms is the call's elapsed time from dispatch to terminal, excluding approval and including the tool's own waiting; undispatched or an invalid time fact is unknown, and a legitimate 0 MUST be kept. The existing execution_time_ms does not replace this elapsed time. No new wrapper is added for system messages and assistant bodies, and the XML adds no identity attributes such as call_id or name. The three protocols share the formatting, plain text and media boundaries are consistent, and this turn's in-memory messages, the persistent views and rebuilds MUST come from the same source.

- **M-11** A user message carries the **intake-moment declaration** `mid_run`: a user message intaken at a step boundary after the run has begun carries `mid_run=true` on the kernel message, in the message list inside the `input.received` body and on the model wire; the intake at run start (the run-opening batch of IB-04) does not carry it. The declaration is stamped by the **intaking party (the producer)** in the intake transaction, and MUST be completed before the `input.received` body is encoded — the journal body and the context view carry the same declaration, and it is not lost after archive restore. On the model wire it is expressed as the attribute `<user received_at="…" mid_run="true">`; an old record without this field is treated as false, and consumers MUST NOT infer the moment from position, time or body. Machine deliveries do not get it: they already have their own `kind` (M-07), and a subagent result arriving mid-run is normal flow and does not trigger "respond first". The product read surface passes the field through as needed.

## 异常和边界场景

> 本表为机器契约值（场景的 `edge:` 字段引用它），在 edge 契约迁入 `contracts/` 之前保持中文。表上方的章节与下方各节的正文是英文权威。

| 场景 | 结果 | 约束 |
|---|---|---|
| 执行快结束时收件箱有新请求 | 当前执行照常结束，消息留在收件箱；上层按唤醒规则判断下一次执行 | K-13 |
| 结束时收件箱只有不唤醒的消息 | 不续跑当前执行，也不凭此自行开始下一次执行 | K-13、W-02 |
| 结束关的 `stop_before` 出错 | 按停处理并留信号，不让坏钩子把执行拖到硬上限 | K-13、K-14 |
| 并发工具按完成顺序结束 | 视图按完成顺序存；发给模型前统一按声明顺序重排 | K-16、M-04 |
| 摘要已保存并重复发送给不同模型协议 | summary-info 标签内固定引导先于正文，说明较早回忆与后续消息的关系；三协议一致，保存正文不变且不因重复投影累积引导 | M-08 |
| 接手已有模型回答但尚未结束的步 | 只补未结束工具并结束原步；新模型调用先经过预算、步边界读入与钩子，当前最终回答不被历史工具回答替代 | K-10、K-11、K-12、K-14、CF-03 |
| 执行开始后用户消息在步边界被读入 | 消息带 `mid_run=true` 到达模型，流水正文与上下文视图同值；执行开始批读入的消息不带 | M-11、IB-04 |
| 归档后恢复会话 | mid-run 声明随 `input.received` 正文原样恢复，重建的上下文与模型 wire 保持同一标记 | M-11、IB-10 |

## Key trade-offs

- **Ending is decided by the current run's result**: after the final answer, wind down through the ending gate, leaving unread messages to the upper layer to schedule the next run by the wake rules. Rejected: vetoing an end whenever the inbox is non-empty — continuously arriving messages would drag a run that has already answered into more model calls, and would also bring pure-maintenance runs into the normal model loop.
- **Tool-result order is handled in the socket's common layer**: chosen — the views store in completion order, and before being sent to the model the model socket's common layer uniformly reorders into declared order. Rejected: reserving a placeholder entry in the view for each call and storing in declared order — one more "placeholder" state and a backfill at the end; also rejected: each provider adapter reordering on its own — the same logic written several times, easily inconsistent.
- **Time is written in a readable format in the host machine's local timezone**: the model reads the local date and time directly with `YYYY-MM-DD HH:mm:ss`, and timezone consistency is guaranteed by the business side. The Provider only formats existing timestamps, changing neither the storage precision nor substituting the current time for a historical message time.

## Glossary

### Terms coined here

| Term | Definition | Used for |
|---|---|---|
| step | Asking the model once + executing all the tools it asks for this time | The kernel's unit of work |
| ending gate | The check port where, before ending, the kernel judges whether `stop_before` explicitly vetoes | Keeping the product's request to continue, without intaking unread messages |
| process event | The step start and step end the kernel hands to the Runtime through `record` | The Runtime records `step.started` / `step.ended` drafts from them; none may be lost |
| hard limit | The cap on step count and token budget, not vetoable | Guaranteeing a run always stops |
