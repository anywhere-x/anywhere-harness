---
id: model-overflow-retry
title: Context overflow - re-call after compaction, and a smaller window takes the same path
proves: [CF-05, R-05, PV-05]
edge: [地基：中途换成窗口更小的模型, 地基：协议错误正文里指明上下文超长]
---

# Context overflow - re-call after compaction, and a smaller window takes the same path

English | [中文](model-overflow-retry.zh.md)

## Given

Reproduced with a real engine process and a scripted model service. Session `s-cx`'s context is already very long.

## When

1. The protocol error body indicates a context overflow: the model provider protocol classifies it as a `context_overflow` failure (PV-05), not an ordinary failure.
2. The Runtime receives this kind of failure: it compacts the context first and then re-calls the model (R-05), not winding down directly.
3. Mid-run the model is switched to one with a smaller window: the context is over the limit for the new model, the call failure is still classified `context_overflow`, and it takes the same "re-call after compaction" path (CF-05, R-05) — switching the model does not change how overflow is handled.

## Then

- All three provider protocols translate "the body indicates overflow" into the same failure category (PV-05).
- The next model call after an overflow happens after compaction (R-05).
- Other failures (non-overflow) do not take the compact-and-re-call path (R-05).

## Glossary

- **Re-call after compaction**: the recovery path that, on a context overflow, folds the history first and then calls the model again.
