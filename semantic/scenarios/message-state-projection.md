---
id: message-state-projection
title: The message-state projection
proves: [SK-03]
edge: [服务接口：提交输入到未知会话或其他产品的会话, 服务接口：提交输入到所属产品的归档会话]
---

English | [中文](message-state-projection.zh.md)

## Given

Two products are registered separately. One product has a created main agent, a dispatched subagent and an archived session.

## When

1. The product submits a message to its own session, submitting with the same request id respectively while pending and after read-in.
2. The product submits to an unknown session, a session id with different letter case and an archived session. The other product submits to this product's active and archived sessions.
3. The product attempts to declare a subagent when submitting input. A legitimate input still finds the main agent through the session binding.

## Then

- Acceptance returns the original request id and `accepted`. A same-id pending input keeps the first committed body. After the earlier input is read in, a same-id submission can produce a new input.
- An unknown session, a session with different letter case and a cross-product session return `SESSION_NOT_FOUND`. This product's archived session returns `SESSION_ARCHIVED`. These requests produce no input.
- A product input targets the session, and a request carrying an extra agent id is rejected. A legitimate main-agent input advances by the queue wake rules.

## Glossary

| Term | Definition |
|---|---|
| pending input | a product input already durably placed in the inbox and not yet read in or withdrawn |
