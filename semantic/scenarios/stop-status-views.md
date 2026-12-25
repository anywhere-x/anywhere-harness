---
id: stop-status-views
title: Two read-side boundaries of stop and view progress — stopping an idle target still writes the delivery, and viewing a running subagent only looks
proves: [BL-08, BL-10, BL-20]
edge: [工具与权限：停止的目标已经空闲, 工具与权限：子代理正在跑，主代理查进展]
---

# Two read-side boundaries of stop and view progress — stopping an idle target still writes the delivery, and viewing a running subagent only looks

English | [中文](stop-status-views.zh.md)

## Given

Reproduce with a real engine process and a scripted model service. Subagent `sub-5` has already finished running
and is idle; another subagent `sub-6` is running.

## When

1. The target of the stop is already idle: the delivery is written as usual and `stopping` is returned; when the delivery takes effect the target is found
   idle, and it is deleted by the idempotent rule (BL-08, BL-10) — between reading the view and committing, the target may
   have just finished, and the stop request cannot be lost because of this window.
2. The subagent is running, and the main agent views progress: running, the latest work rounds and the Todo progress are returned, changing none of its state (BL-20, BL-21).

## Then

- A stop request is recorded first and takes effect later: idle is not a reason for rejection (BL-08).
- Viewing progress is a pure read: the summary is redacted and has an output budget, returns no raw arguments, thinking or tool result bodies, and does not disturb the target (BL-20).

## Glossary

- **Idempotent deletion** means that when the delivery takes effect the target has nothing left to do, so the delivery row is deleted directly, writing no wind-down.
