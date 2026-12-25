---
id: manual-compaction
title: A manual compaction takes effect at the current safe point and keeps the run and step identities
proves: [CP-10, CP-11, CP-12, CP-13, CP-14, CP-15, CP-16, D-07, A-06]
edge: [地基：代理空闲时用户请求压缩, 地基：执行中在步边界读到压缩请求, 地基：等收件箱时用户请求压缩, 地基：压缩请求与预判同时满足, 地基：压缩请求声明不进模型输入, 地基：一步做到一半用户请求压缩, 地基：主动压缩失败]
---

English | [中文](manual-compaction.zh.md)

## Given

The main agent has a stretch of compactable history, and the compaction threshold is not triggered. The product declares the compaction intent through an ordinary user message, along with whether the message enters the model input.

## When

1. A message that came only for compaction is received while the agent is idle; a maintenance run starts and ends after compaction; ordinary requests arriving during the compaction are kept for the next run.
2. A normal run receives the request after the starting step's prediction and before the model call. After intake, compaction happens first, then this step's model work begins.
3. The request arrives while the model is being called. The model returns safely, the tool batch of that answer is executed to completion as usual, and it is intaken and compacted before the original step's wind-down completes, keeping the original call id; tools do not stall during compaction.
4. The request arrives while a tool is executing. The dispatched tools return safely; it is intaken and compacted before the current step ends, then running continues.
5. The request arrives during the final-answer model call. The final answer returns safely, and it is intaken and compacted before the same step ends, while the ordinary new question stays in the inbox.
6. The request arrives while waiting for the inbox; the wait completes and the original step resumes; compaction happens first before the original step's safe wind-down, then the loop continues.
7. The same request id is sent repeatedly; then a new request is sent whose summary will fail; after compaction the prediction threshold is still judged as usual.

## Then

- The compaction request is still a user message carrying two declaration fields, with only the ordinary inbox entry and no second queue or new journal type.
- The idle maintenance run has no normal model step and ends as completed after compaction; a new request during compaction does not make the maintenance run continue.
- When the intake point is later than pre_step, the same before_model completes compaction first, and the context the model first uses already contains the summary, not waiting for the next step.
- An in-flight model or tool is not cancelled or replayed. Compaction happens after the original step's model.call and before step.ended; the tool calls of the same answer and the step end keep the original step number, and the run id is unchanged. The compaction maintenance row itself occupies no step.
- The final answer and the wait resumption likewise consume the intent before the original step's wind-down, avoiding one extra wake of a maintenance run; an ordinary new question is not swallowed by the dedicated intake.
- When entering the model input is no, there is only the user message in the timeline and journal; when yes, it enters the context as usual, kept or entering the summary by the cut-point rule.
- The summary uses the configuration carried by the request, and the tool assembly of the step already begun is unchanged. The same request is intaked once and compacted once.
- A failed manual summary leaves failed, the original context is unchanged, and after the intent is consumed it does not retry automatically; the idle maintenance still ends, and normal runs continue. Subsequent safe points still judge the prediction threshold.

## Glossary

- **Safe point**: the moment when in-flight operations have already wound down and compaction can be completed first before continuing the work.
- **Compaction intent**: the field by which the producer explicitly declares a compaction request.
