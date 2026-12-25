---
id: subagent-pending-in-main-chat
title: A subagent's pending item appears in the main chat
proves: [SV-12]
edge: [服务接口：子代理等待人工审批或产品工具答复]
---

English | [中文](subagent-pending-in-main-chat.zh.md)

## Given

The product opens only the main chat. A registered direct subagent is executing a task.

## When

1. The subagent requests a human approval or raises a question needing the product's response. The product receives the committed update, then reopens the main chat.
2. Respond in the main chat by the original block id. During another question, stop the subagent, verifying a direct stop and a delivery stop respectively.

## Then

- Both the main chat's committed update and the snapshot at reopening carry the subagent's pending-response item, keeping the original block id and the subagent id.
- The response advances the original subagent. After the response or stop commits, the main chat receives an update withdrawing the item.

## Glossary

| Term | Meaning |
|---|---|
| block id | The stable id the engine allocates to a pending-response item |
