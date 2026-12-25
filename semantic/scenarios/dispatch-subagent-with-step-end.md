---
id: dispatch-subagent-with-step-end
title: When dispatching a subagent is this step's only call, it commits with the step wind-down
proves: [C-03, C-05, R-03, SA-01, SA-02, SA-03]
edge: [地基：派遣子代理且为本步唯一工具调用, 地基：派遣之后、子代理登记之前查子代理列表或快照]
---

# When dispatching a subagent is this step's only call, it commits with the step wind-down

English | [中文](dispatch-subagent-with-step-end.zh.md)

## Given

The main agent's step has only the SA-01 dispatch call, no other tool call, and goes through no approval. The subagent definition is in the definition list of the time. `step.started` and `model.call` are still in the pending-follow buffer.

## When

1. Adjudication allows; the engine completes this dispatch and ends this step.
2. The same commit writes this step's journal and the cross-agent delivery, and registers `creation_state=dispatched`.
3. Another commit of the same shape rolls back after being written.

## Then

- The successful commit contains `step.started`, `model.call`, `tool.dispatched`, `tool.ended`, `step.ended`, the cross-agent delivery and `creation_state=dispatched` at the same time.
- After the rollback none of these exist: no journal for this step, no delivery, and no `dispatched` registration.
- `session.created` still appears only after the delivery takes effect. After the successful commit and before the subagent is registered, the list shows "dispatched, not yet registered".
- There is no separate commit containing only `tool.dispatched`.

## Glossary

- **Dispatch**: the main agent's SA-01 call, whose result is dispatched plus the subagent id, writing no wait.
- **Dispatched, not yet registered**: the row on the subagent list with `creation_state=dispatched` (SA-06).
