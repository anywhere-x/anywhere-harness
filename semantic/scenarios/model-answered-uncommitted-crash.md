---
id: model-answered-uncommitted-crash
title: The model has answered, and the process disappears before the next commit point
proves: [C-05, C-07, R-06, S-07, T-10]
edge: [地基：模型已回答、下一个提交点之前进程消失]
---

# The model has answered, and the process disappears before the next commit point

English | [中文](model-answered-uncommitted-crash.zh.md)

## Given

A run of the main agent has already intaken the user message. The model gives a complete answer containing one tool call not yet dispatched. This answer and this step's `step.started` are still in the pending-follow buffer, and the next commit point has not yet landed. The answer is visible on the live preview.

## When

1. The advancing node disappears before the dispatch commit.
2. Another node takes over this run.

## Then

- The journal has neither this step's `step.started` nor `model.call`, and no `tool.dispatched` either.
- Takeover does not reuse the answer in memory; it asks the model again from the previous commit point and writes no `run.ended`.
- An unlanded answer does not count as "the step already has a completed model answer". No formal timeline card remains because of the live preview before the disappearance.

## Glossary

- **Pending-follow buffer**: rows already accepted, entering the journal with the next commit point in the same transaction (C-05).
- **Live preview**: temporary output displayed on the timeline before landing; the formal card appears when `model.call` lands.
