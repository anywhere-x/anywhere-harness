---
id: model-all-failures-bounded-retry
title: All model-call failures share one configurable retry budget
proves: [R-02, DC-03, PV-03, PV-05, CP-05]
edge: [地基：模型调用出现暂时失败、其他失败或未分类异常]
---

# All model-call failures share one configurable retry budget

English | [中文](model-all-failures-bounded-retry.zh.md)

## Given

A model call may meet HTTP errors, in-stream failures, a broken stream, unclassified exceptions, a missing complete answer or a call-preparation failure. A request may declare a retry count; when it does not, the unified default is used.

## When

1. Each kind of failure is made to happen and then recover, including in-stream errors of the three model protocols and failures after partial output already exists.
2. With no retry count declared, failures are made to keep happening; then 0, 1 and several are configured separately, observing the real call count and the wait durations.
3. Stop during a call and during a retry wait; in another case make the model report context overflow, or make the commit fail while the complete answer is being written.
4. Repeat for the compaction summary the failure-then-recover, budget-exhausted, stop and context-overflow scenarios.

## Then

- Transient failures and other failures are both retried under the same budget, and unclassified exceptions do not bypass it either; the half-finished text and tool calls of a failure are not handed to the kernel as a complete successful answer, and the next attempt uses its own output and tool identities.
- The default is 10 retries, i.e. at most 11 calls; a request's non-negative integer retry count takes effect as-is, 0 disables retry, and an illegal count is rejected at the configuration entry. The default waits are 1, 2, 4, 8, 16, 30 seconds in turn, then capped at 30 seconds; a suggested wait is likewise capped at 30 seconds.
- Asking the model once produces only one final model-call record, with the attempt count, each failure's original category and the wait durations accurate; only after the budget is exhausted does it end by the last failure category, and the error body and credentials do not enter the record.
- Stopping cancels immediately and sends no next request; a context overflow is handed to compaction and then re-called, and a commit failure or loss of the execution right does not cause the model request to be resent.
- The summary call likewise uses the same budget and backoff; during retries the context stays as it was, bookkeeping happens only by the final compaction result, and no model-call journal is added; a context overflow of the summary itself hands back a failure directly, without recursively compacting itself.

## Glossary

- **Retry count**: the maximum number of further attempts allowed after the first call fails, not counting the first call.
- **Other failure**: the diagnostic category `fatal`, which preserves the nature of the failure but likewise goes through bounded retry.
