---
id: hook-start-abort-boundaries
title: A waking message withdrawn at run start, and injection rejected after archiving
proves: [HK-10, IB-06, IB-08, AR-03]
edge: [工具与权限：唤起消息在提交前被撤回, 工具与权限：代理已归档时注入写入被拒]
---


# A waking message withdrawn at run start, and injection rejected after archiving

English | [中文](hook-start-abort-boundaries.zh.md)

## Given

A user message waits to wake the agent; the step-boundary hook at run start appends a system notice. Another session's pending list has already been obtained, but the session is archived before the injection is written.

## When

1. Withdraw the waking message during the hook round trip, or before the intake commit.
2. Check the run journal, the model call and the unread injection, then send a new user message and run normally.
3. Run the injection against an archived agent, using the handler's fail-open and reject-and-continue policies respectively.

## Then

- When the withdrawal takes effect first, no run start or input journal is written and the model is not asked; an injection cannot start a run in place of a real waking message, and the orphan injection is cleaned up (HK-10, IB-06, IB-08).
- The later new user message triggers a run normally, and both its body and this round's injection are visible to the model (HK-10).
- The archived agent rejects the injection and produces no hot journal or inbox row; it either fails open or reports a hook failure per policy, and both leave a write-rejected diagnostic (HK-10, AR-03).

## Glossary

- **Waking message**: the inbox message, selected by explicit message kind and wake flag, that makes this round's run start.
