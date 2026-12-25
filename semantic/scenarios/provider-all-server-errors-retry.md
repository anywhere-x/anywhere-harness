---
id: provider-all-server-errors-retry
title: All provider 5xx responses are retried under the same budget across the three protocols
proves: [PV-05, R-02]
edge: [地基：供应商返回扩展 5xx 状态后恢复]
---

# All provider 5xx responses are retried under the same budget across the three protocols

English | [中文](provider-all-server-errors-retry.zh.md)

## Given

The model service first returns a server error once and then returns to normal; the error body contains external text that must not be persisted.

## When

1. The model is requested through the Chat Completions, Messages and Responses protocols separately; the service first returns 500, 507, 508, 520, 521, 522, 524, 529 or 599, then answers normally.
2. Also tested: always returning 520 until the budget is exhausted, and cancelling during the backoff after a real 520.
3. The existing transient-state and fatal-state classifications are verified at the same time.

## Then

- All errors from 500 to 599 are handled as retryable; a call that recovers after one failure leaves only one successful outcome, the attempt count is 2, and the retry facts accurately record the failure category and the wait duration (PV-05, R-02).
- 408, 409 and 429 remain transient failures, and 400, 401, 403, 499 and 600 keep the other-failure category; both are retried under the same budget, recovering succeeds, exhausting the budget leaves an explicit failure, and cancelling a backoff sends no next request (PV-05, R-02).
- The reasons in the journal, context and timeline use only the closed safe classification and status, containing no external body, service address or request credential (PV-05).

## Glossary

- **5xx**: all HTTP status codes from 500 to 599.
