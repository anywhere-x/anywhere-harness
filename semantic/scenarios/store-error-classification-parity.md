---
id: store-error-classification-parity
title: Real storage errors and transient contention keep different handling
proves: [N-09, N-13, DC-01]
edge: [运行设施：数据库返回永久或未知错误]
---

# Real storage errors and transient contention keep different handling

English | [中文](store-error-classification-parity.zh.md)

## Given

A storage component may run into a transient lock contention, and it may also run into errors that immediate retry cannot eliminate, such as a missing table. The execution core can consume only the classification the component declares.

## When

1. Bring about a transient lock contention on each of the two databases separately, and continue once the contention is released.
2. Trigger a real error such as a missing table on each separately, and observe whether the commit entry retries and how it finally fails.
3. Check whether the component's retry declaration belongs to the complete port contract.

## Then

- A transient contention may be retried by the unified policy; a real error is not repeatedly retried as database busy, nor replaced by a retry-exhausted assertion.
- The classification is explicitly declared by the component, without the execution core interpreting the error body or inferring the implementation type.
- The port explicitly specifies the retry classification capability; a missing declaration MUST NOT be interpreted by the caller into some default policy.
- An unknown or missing database error code is explicitly not retryable; it is not inferred from the error text or from the whole exception class.
- Every commit entry and derived entry consumes the same classification; the number of retries is bounded, and on exhaustion the last original database exception is kept.
- Only the party owning the outermost atomic transaction may retry the whole batch; a nested transaction retries no part, and after a failure it clears the fake write result and keeps the to-be-committed buffer. Transaction ownership is judged by the current calling thread; an active transaction on another thread cannot make an ordinary commit or a buffer flush skip the whole-batch retry.

## Glossary

- Error classification: the component's declaration of whether a failure is a transient contention that retrying is allowed for.
- Real error: a structural, input or execution error that repeating the same operation cannot eliminate.
