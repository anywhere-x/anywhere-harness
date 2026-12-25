---
id: sdk-request-idempotent
title: Two boundaries of request idempotency - same id, same result; same id, different content refused
proves: [SK-01, RQ-02]
edge: [服务接口：同一请求编号重发创建会话, 服务接口：同一请求编号、内容不同]
---

# Two boundaries of request idempotency - same id, same result; same id, different content refused

English | [中文](sdk-request-idempotent.zh.md)

## Given

Reproduce with a real engine process plus a scripted model service. The product
backend `app-1` calls the service interface to create a session, and later
resends the same request id through the fork interface.

## When

1. The same request id resends session creation: it lands on the same session, and no second one is created (SK-01, RQ-02).
2. The same request id with different content (say a different fork point): refused — the id has already been bound to one content, and changing the content does not overwrite it (SK-01, RQ-02).

## Then

- The request id is an idempotency key of "id + content": the same id with the same content returns idempotently, and the same id with different content is rejected as a conflict (RQ-02).
- The new session id is derived from the caller and the request id, and a resend yields the same id (RQ-02).

## Glossary

- **Request conflict**: the same request id coming again with different content; rejected as a conflict, without overwriting.
