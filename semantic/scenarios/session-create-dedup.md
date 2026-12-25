---
id: session-create-dedup
title: A create-session request sent twice lands on the same session
proves: [RQ-02]
edge: [运行设施：同一个创建会话的请求送了两次]
---

# A create-session request sent twice lands on the same session

English | [中文](session-create-dedup.zh.md)

## Given

The product backend initiates session creation against the authenticated service interface. After receiving the receipt the engine restarts, and the product retries with the original request id.

## When

1. The same create-session request (the same request id) is sent twice: the second does not create a new one, and lands on the session created the first time (RQ-02).
2. The session id the caller gets is the same both times — the retry is not a new session.

## Then

- The request id is the idempotency key: same id, same result (RQ-02).

## Glossary

- **Request id**: the unique key the caller generates for each request; the server deduplicates by it.
