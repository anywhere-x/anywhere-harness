---
id: ai-review-model-bounded-retry
title: AI review retries the model call inside the existing approval deadline
proves: [RV-04, RV-06, R-02]
edge: [工具与权限：审查模型调用失败后重试、停止或到达截止时间]
---

# AI review retries the model call inside the existing approval deadline

English | [中文](ai-review-model-bounded-retry.zh.md)

## Given

An AI approval has started; the review model configuration may declare the retry count, and the approval carries its own deadline.

## When

1. The review model meets a transient failure, another failure, an unclassified exception or a missing complete termination message, then recovers or keeps failing until the budget is exhausted.
2. The approval is stopped while a call is in progress and while a retry wait is in progress, or the approval is allowed to reach its deadline.
3. Separately, the model is made to give a judgement structure that is not the agreed one, or writing the conclusion back and the wake are made to fail.

## Then

- A model call failure within the same approval is retried under a unified budget and backoff, defaulting to 10 times, and may also be set to 0 explicitly; it adds no approval and does not execute the tool under review.
- Before a retry, the approval's persistent pending facts and deadline are checked for whether it may still continue; after a stop, an ending or the deadline no further model attempt is initiated, the wait ends at once, and a single call MUST NOT cross the remaining approval term.
- Only a complete and structurally legal judgement can decide allow or deny; an exhausted model call budget or an illegal judgement structure is denied as unavailable, and a context overflow fails directly.
- An illegal judgement structure is not reviewed again; a failure to write the conclusion back or to wake only records a safe diagnostic, does not call the model again, and does not restart an approval that has ended.

## Glossary

- **Approval deadline**: the latest moment this approval may wait; model retries MUST NOT extend it.
