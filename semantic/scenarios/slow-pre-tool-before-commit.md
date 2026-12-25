---
id: slow-pre-tool-before-commit
title: The model has answered and the pre-call hook has not yet returned
proves: [C-05, T-11]
edge: [地基：模型回答后、调用前钩子尚未返回]
---

# The model has answered and the pre-call hook has not yet returned

English | [中文](slow-pre-tool-before-commit.zh.md)

## Given

In the main agent's step the model has already given a complete answer declaring one tool call with external side effects. The pre-call hook will pause for a while before returning. The answer and `step.started` are still in the pending-follow buffer.

## When

1. The pre-call hook has not yet returned. The journal, the formal timeline cards and the live preview are observed.
2. The hook returns and allows. The engine commits the dispatch, and only then hands the tool to the executor.
3. In another run, the hook is called at the same point after the answer, and it returns reject.

## Then

- Before the hook returns: the journal has neither this step's `step.started` nor `model.call`; the formal timeline cards are not there yet; the live preview displays this answer.
- After allow: `step.started`, `model.call` and `tool.dispatched` are committed together, and only then does the executor receive this call.
- After reject: the completed `model.call` keeps the tool call and lands in the same commit as the corresponding `tool.ended(denied)`, writing no `tool.dispatched`.

## Glossary

- **Pre-call hook**: a product endpoint called synchronously before dispatch; it may reject or rewrite arguments.
- **Live preview**: the temporary display before landing.
