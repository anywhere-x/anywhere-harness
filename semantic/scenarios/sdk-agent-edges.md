---
id: sdk-agent-edges
title: The boundaries of stopping an agent and session input
proves: [SK-03, SK-05]
edge: [服务接口：提交输入到未知会话或其他产品的会话, 服务接口：停止已结束的主代理 Run, 服务接口：停止不存在或属于其他产品的会话]
---

# The boundaries of stopping an agent and session input

English | [中文](sdk-agent-edges.zh.md)

## Given

Reproduce with a real engine process plus a scripted model service. The product backend calls the service interface to send a message to main agent
`m` and to deliver a stop.

## When

1. Submit input to a non-existent session, receiving `SESSION_NOT_FOUND` (SK-03).
2. Stop the observed main-agent Run, receiving the original id and `accepted`. After the session starts its next Run, retry the original id, receiving `not_active` (SK-05).
3. Another product submits the same stop request, receiving `SESSION_NOT_FOUND` (SK-05).

## Then

- A closed Run has only one terminal state. Retrying the stop keeps the current Run's execution right (SK-05).
- A product can stop only its own session (SK-05).

## Glossary

- **Run**: one execution within a session from start to terminal state.
