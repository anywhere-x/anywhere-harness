---
id: step-close-batch
title: The step wind-down merges the tool result and the step end into one commit, and the buffer does not survive a suspension
proves: [C-03, C-05, C-07, S-02]
edge: [地基：工具已交回结果、进程在步收尾提交前消失]
---

# The step wind-down merges the tool result and the step end into one commit, and the buffer does not survive a suspension

English | [中文](step-close-batch.zh.md)

## Given

Step 1 of a run of the main agent dispatches one ordinary synchronous tool, and the advancer holds the lease. Another branch is prepared to make the advancing node disappear before the step wind-down commits.

## When

1. The device hands back the tool result, the tool socket records `tool.ended` in the pending-follow buffer (returning it as "accepted"), and the kernel continues with the result within the step.
2. The step wind-down commit writes the `tool.ended` in the buffer and `step.ended` together in one transaction; the run goes on to the next step as usual, until the terminal.
3. When the next tool is dispatched the buffer is non-empty: the commits of dispatch and block start, and of the terminal, carry the non-empty buffer away with them.
4. In another run, the advancing node is lost after the tool result has entered the buffer but before the step wind-down commits, and a new node takes over.

## Then

- Normal advancing: `tool.ended` and `step.ended` land in the same transaction, and the journal row order is exactly as with row-by-row commits; the dispatch is still its own transaction (side-effect fence).
- In a two-step, single-tool run, the first step's tool result commits with the step end. The second step's plain-text reply needs no dispatch, adjudication or manual compaction, and the model reply, step end, Run closure and lease release commit in the same transaction.
- The buffer is emptied before suspension: the block-start and terminal commits carry the non-empty buffer away with them, and the buffer does not survive a suspension.
- The process disappears before the step wind-down: the journal has no `tool.ended` row (C-07), takeover closes it as "dispatched without result", the model receives a tool result of `interrupted · unknown` (S-02), and the device side effect is not dispatched again.

## Glossary

- **Pending-follow buffer**: draft rows in the commit port waiting to land in the same transaction with the next commit (C-05).
