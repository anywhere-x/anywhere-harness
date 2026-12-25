---
id: stop-before-model-persisted
title: Stopped after the model has answered but before it is persisted
proves: [C-05, L-09, M-03, S-05]
edge: [地基：模型已回答、工具尚未派发时被停止]
---


# Stopped after the model has answered but before it is persisted

English | [中文](stop-before-model-persisted.zh.md)

## Given

In one run of the main agent, the model has already given a complete answer; its body, thinking and several tool calls have all appeared on the live preview. None of these tools has been dispatched yet. `step.started` and the completed `model.call` are still in the pending-follow buffer, not yet persisted.

## When

1. The product's user requests a stop, and the stop lands in the same process that holds the pending-follow buffer. That process still holds a valid execution right.
2. That process reads only the completed body and thinking, then commits the stop wind-down. Only after the wind-down commits successfully are the same rows cleared; on failure they are kept. While the holder is committing, these rows stay in the buffer, and the holder sends only a copy into the transaction.
3. In another run of the same shape, the stop lands on a node that is not the buffer holder, and the buffer is gone.

## Then

- Same process: the journal does not keep that completed `model.call`. The stop wind-down writes `model.call(interrupted)`, with the body and thinking being the completed state as read, and the tool calls are not in this message. Reading does not clear the buffer; only after the wind-down commits successfully are the same rows cleared, and on failure they are kept. During the holder's commit the buffer still holds the same complete answer: after the holder's commit succeeds it clears by the same identity, on failure it keeps, and on losing the right it discards. If the right is lost, this wind-down writes nothing.
- When the same process writes `model.call(interrupted)`, it writes no `tool.ended` and fills in no `ToolMessage`. `step.started` lands in the database in the same batch as this row, followed by this step's end and `run.ended(interrupted)`.
- The other node: the buffer is not in that process, and the stopping node cannot tell whether the model is still being asked or has answered without being persisted, so it gathers from live as if the model were being asked. When all is empty it writes only the final state, writing no `model.call` and no `model.call(interrupted)` with an empty body. It writes no `tool.ended` and fills in no `ToolMessage`.
- The formal cards on the timeline appear with this persistence. The live preview is responsible only for display before persistence.

## Glossary

- **Stopping node**: the node that actually executes the stop (S-05).
- **Live preview**: the temporary display before persistence; the formal cards appear with the commit.
