---
id: model-output-idle-timeout
title: A live model connection with no effective increment times out on its own
proves: [PV-11, PV-05, R-02]
edge: [地基：模型仅有心跳或用量而无有效增量]
---

# A live model connection with no effective increment times out on its own

English | [中文](model-output-idle-timeout.zh.md)

## Given

The product configures the model's network timeout and the effective-increment timeout separately. When the effective-increment timeout is not filled in, 180 seconds is used; an explicit value must be a positive finite number of seconds. The model may keep sending heartbeats, empty deltas or usage statistics without producing new body, reasoning or tool-call content.

## When

1. In each of the three model protocols, the request is made to produce no first effective increment after being sent, or to stall after some output; the connection still keeps heartbeats or other content-less events.
2. Real body, reasoning or tool-call deltas are produced continuously before the independent deadline, and then the deltas are stopped separately or the call completes normally.
3. After a timeout, the retry is made to recover successfully or to keep stalling until the budget is exhausted; stopping happens during the wait for an effective increment and during a retry wait separately.
4. The independent parameter is passed in through the configuration chain of the main model, subagents, the compaction summary and the approval model, covering the default, an explicit positive decimal and an illegal value separately.

## Then

- Both the first wait and a stall mid-output interrupt this request by the independent deadline; heartbeats, empty deltas, response headers and usage statistics cannot extend the effective-increment deadline, and the network timeout still takes effect independently.
- Real body, reasoning and tool-call deltas all renew it, and a call can complete even when it is longer than the independent deadline; no half-finished content is taken as a complete successful answer.
- A timeout is classified as a retryable fault, using the existing retry budget and backoff; each attempt restarts the timer, in-flight read resources are cleaned up before the next attempt, and unfinished tasks do not keep accumulating.
- Stopping cancels immediately; the cancellation is not rewritten as a timeout and starts no extra retry.
- The four kinds of model call use the same effective-increment semantics, with a default of 180 seconds; an explicit positive finite value passes through and is kept in the configuration read-back, and zero, negative numbers, non-finite numbers, booleans and wrong types are rejected at the entry.

## Glossary

- **Effective-increment timeout**: the longest continuous time waiting for the first or the next actual body, reasoning or tool-call content, independent of whether the network is still transmitting data.
