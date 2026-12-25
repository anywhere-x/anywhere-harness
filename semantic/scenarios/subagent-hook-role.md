---
id: subagent-hook-role
title: A subagent's hook callback carries its own agent id
proves: [HK-01, SA-08]
edge: [工具与权限：子代理也带 hooks 配置]
---

English | [中文](subagent-hook-role.zh.md)

## Given

The subagent's effective configuration contains a step boundary hook, and the handler decides whether to inject content by session and agent id.

## When

1. The subagent starts running and reaches the step boundary before the model call.
2. The hook receives the request and returns a notice for the subagent.

## Then

- The hook is called normally; the request's `session_id` is the same as the main agent's, and `agent_id` is the subagent's id.
- The notice enters the subagent's context, and the main agent's context does not have this notice.

## Glossary

- **Hook**: the interface by which the product receives engine requests at agreed moments and returns its handling opinion for that moment.
