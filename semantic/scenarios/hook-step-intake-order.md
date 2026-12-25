---
id: hook-step-intake-order
title: The step boundary hook divides the pending batch and the injection order
proves: [HK-10, IB-08]
edge: [工具与权限：执行开始与第一个步边界步号同为 0, 工具与权限：钩子往返期间新到一条用户消息]
---

English | [中文](hook-step-intake-order.zh.md)

## Given

On the agent's first run, the initiating message carries the step boundary hook configuration.

## When

1. The hook receives the pending list of the run start. A second user message is delivered before it returns a system notice.
2. The hook receives a new pending list at the first step boundary, and returns another system notice.
3. In another run, the product withdraws the only input in the list during the callback at the first step boundary. Let the old callback return injected content and a failure response respectively.

## Then

- The run start's list contains only the initiating message, and the second message appears in the first step boundary's list.
- The two injections use the source key of their own intake point, and both are intaken as system notices that do not wake.
- The model sees the first message and the first notice, and then the second message and the second notice.
- After the withdrawal the engine calls the hook again with an empty list, using a new event id. The old answer injects no content and does not end the execution.

## Glossary

- **Intake point** means the boundary at the run start or before starting a step where the inbox is read.
