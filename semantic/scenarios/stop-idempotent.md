---
id: stop-idempotent
title: Repeated stops and late results, and a race between two explicit single-subagent stops
proves: [S-03, S-05, S-06, O-04]
edge: [地基：停止后工具结果才送到, 地基：停止请求重复到达（代理已空闲）, 地基：产品与工具显式停止同一个子代理]
---

English | [中文](stop-idempotent.zh.md)

## Given

A subagent dispatched by the main agent is executing a tool; both the product and the main agent may explicitly request stopping this subagent.

## When

1. A stop request arrives repeatedly at an agent that is already idle.
2. The stopped tool's result arrives late.
3. The product and the stop-subagent tool target the same subagent at the same time, and the two deliveries take effect separately.

## Then

- A repeated stop returns already idle truthfully, without repeating the wind-down.
- The late tool result is discarded directly, entering neither the journal nor the context.
- The two explicit stop deliveries have independent identities; the one arriving first ends the run and hands back a result, and the one arriving later finds the agent idle and only deletes the delivery, without ending or handing back again.

## Glossary

- **Explicit single-subagent stop**: a request that explicitly names one subagent; stopping the main agent itself produces no such request.
