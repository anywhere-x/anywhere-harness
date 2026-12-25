---
id: one-run
title: One run - from the user message to the end of the run
proves: [AG-01, AG-02, C-03, C-05, IB-04, IB-11, K-10, M-03, R-01, R-03, T-07, T-24, TS-03]
edge: [地基：执行开始前，唤起它的消息被撤回]
---

# One run - from the user message to the end of the run

English | [中文](one-run.zh.md)

## Given

Session `s-42` has been created, main agent id `m`. The configuration has one tool source carrying the static tool `Read`. `tools.resolved` (`initial`) is written before the first model call, and an empty source set is allowed.

## When

1. The product writes a user message with request id `R-1` into the main agent's inbox, with the title "read the logs", wakeable.
2. The advancer wins the lease and the run starts: in the same transaction it intakes the inbox and writes `run.started`. The run title takes this message's title.
3. The tool-source preparation after the run starts writes out `tools.resolved`. When the next commit is the step boundary, it is in the same transaction as the step-boundary injection rows, placed before them. First step: after the step boundary it enters `step.started`, and the model calls `Read`. `Read` has external side effects. After adjudication allows, `step.started`, `model.call` and `tool.dispatched` are committed together, and only then is the read handed to the device. When the tool is done, `tool.ended` (with a `ToolMessage`) is recorded in the pending-follow buffer, and the step wind-down merges it with `step.ended` into one commit.
4. Second step: the model gives a final answer with no tool call. The ending gate does not ask to continue. The buffered `step.started` and `model.call`, together with `step.ended` and `run.ended`, are merged in order of occurrence into one terminal commit. The wind-down neither checks nor intakes the inbox.

## Then

- The order of journal rows is: `run.started` and `input.received` in one commit; `tools.resolved` and the immediately following step-boundary injection rows in one commit, `tools.resolved` first; the first step's `step.started`, `model.call` and `tool.dispatched` in one commit; `tool.ended` and `step.ended` in one commit; the second step's `step.started`, `model.call`, `step.ended` and `run.ended` in one terminal commit.
- Exactly one `ToolMessage` per call id (M-03).
- In `view_agent` this agent returns to idle, the last run's title is "read the logs", and the outcome is completed.
- Corner case of withdrawing the message before the run starts: when the withdrawal commits first, the intake cannot delete this row, the run does not start, `run.started` is not written, and the lease is released (IB-06).
