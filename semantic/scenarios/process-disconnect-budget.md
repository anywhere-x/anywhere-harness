---
id: process-disconnect-budget
title: When the device stays disconnected and the wait budget is exhausted, the registration is still kept
proves: [BP-05, BP-07, DV-07]
edge: [执行设备环境：等待者连不上设备（引擎正在重启、设备暂时不可达）]
---

English | [中文](process-disconnect-budget.zh.md)

## Given

A background process is already registered, and the device can never be connected to. The waiter uses the backoff intervals and the cumulative wait budget the spec provides.

## When

1. Every connection fails; the waiter doubles from the initial interval each time and keeps retrying after reaching the single-wait cap.
2. When the cumulative wait budget no longer allows the next complete backoff, the waiter stops retrying.

## Then

- All the connection attempts and backoffs over the complete budget period are gone through, and the process is judged neither lost nor ended early.
- Even when the wait budget is exhausted, no outcome is settled and no notification is sent; the original registration is kept for the user to abandon explicitly.

## Glossary

- **Backoff**: after a connection fails, the retry interval is lengthened step by step, avoiding continuously sending requests to a faulty device.
