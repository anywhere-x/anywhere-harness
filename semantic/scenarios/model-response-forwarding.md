---
id: model-response-forwarding
title: The latest value of a declared response header is forwarded and recovered
proves: [CF-25, PV-07]
edge: [地基：声明响应头更新、缺失、恢复或来源变化, 地基：响应头随错误、重试或恢复续传]
---

English | [中文](model-response-forwarding.zh.md)

## Given

The product declares only the response headers that need forwarding and the target request headers; the model upstream returns both the declared items and other headers.

## When

1. Responses of the same task return A, B and then a missing header in turn; requests continue, and after a commit the database is closed and reopened.
2. A retryable error is returned once together with a new valid header; in another case an empty value or a duplicate header is returned.
3. The task is changed, the source is changed and switched back, or the rule is removed, then requests continue.

## Then

- Subsequent requests carry A, B, B, and recovery after restart uses the latest committed value; a new value from an error response is used for the retry immediately.
- An empty or duplicate value does not update; header-name comparison is case-insensitive; only declared items are saved and their values are sealed, and other headers are not recorded.
- A new task, source and rule do not cross state; a persistent forwarding call without a master key fails before going out, and the error contains no header value.

## Glossary

- Declared item: a source header listed in the product's response-header forwarding mapping.
- Latest value: the last valid single value received in order by this agent.
