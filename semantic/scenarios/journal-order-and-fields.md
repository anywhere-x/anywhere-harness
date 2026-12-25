---
id: journal-order-and-fields
title: Journal order and fields: nested background, intake timing, usage, paging cursors
proves: [CP-09, T-03, T-06, T-07, M-05, V-16, HK-09, BL-12, BL-22]
edge: []
---


# Journal order and fields: nested background, intake timing, usage, paging cursors

English | [中文](journal-order-and-fields.zh.md)

## Given

The engine runs in single-machine mode: a mock model (real HTTP), a local device, SQLite. The product creates a session and sends messages through the entry; the main agent dispatches a subagent with inherited background, opens one inbox wait, and triggers one compaction and one hook timeout.

## When

1. The main agent dispatches a subagent with inherited background: the background is written as the `messages` field of `session.created` in the same transaction as that row, before the task given to it; other agents' `session.created` carries no `messages` (T-03).
2. The run starts: intake writes `input.received` (step number 0, C-10), and only then the first `step.started` — intake always comes before the start row of the step it is in (T-06).
3. Tool sources write `tools.resolved` after this batch of intake and before the first `step.started`; when the configuration changes midway, the new `tools.resolved` lands after the `input.received` it takes effect on and before the next `step.started` (T-07).
4. The model answers: `AssistantMessage` carries `usage` (prompt/completion/total/cached/cache_creation), `model`, `finished_reason`, `latency_ms`, `ttft_ms`, `throughput_tps` (M-05).
5. The agent opens `WaitMailbox`: the argument `wait_for` (≤20 characters, for display) comes before `timeout_ms` (required, 5 seconds to 15 minutes); whether to really suspend is judged by the Runtime (A-07), and the tool does no check — on skip it hands back `status = "skipped"` (BL-12, BL-22).
6. A synchronous hook is configured with a very short `timeout_s`: a round trip that times out is handled per `on_failure`, the delay is counted at the position it is in, and the commit is not held (HK-09).
7. The agent is stopped during compaction: exactly one row `context.compaction(interrupted)`, without cut point or summary, and the manual compaction's intent is consumed as usual (`intent_through`) (CP-09).
8. The product pages the timeline: the cursor is the run-card coordinate `(row number, in-row index)`, paging forward reads run cards and entries with earlier coordinates, and `has_more` and the next-page cursor are encoded by the interface layer (V-16).

## Then

- The subagent's background is only in `session.created.messages`, in the same transaction as that row and before the task (T-03).
- The step number of `input.received` is the previous step's (0 for the run-start batch), and its position is before the `step.started` of the step it belongs to (T-06, C-10).
- `tools.resolved` sits between the intake it takes effect on and the next `step.started` (T-07).
- Every `AssistantMessage` has complete usage and elapsed-time fields (M-05).
- `WaitMailbox`'s argument shape and skip semantics are as the constraints state, and the tool makes no judgement beyond its remit (BL-12, BL-22).
- A hook timeout follows `on_failure`, and the round-trip duration is counted at its position (HK-09).
- A stop interrupting compaction records only one interrupted row, and the intent-consumption rule distinguishes "stop" from "crash" (CP-09).
- The timeline pages by run, and the cursor's forward direction is monotonic (V-16).
