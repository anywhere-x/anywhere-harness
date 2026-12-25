---
id: subagent-lifecycle
title: Subagent lifecycle: follow-up, handing back a result, explicit stop
proves: [SA-04, SA-05, SA-08, O-03, O-04, O-09, S-05, S-06]
edge: [地基：子代理被显式停止收尾（产品或工具）, 运行设施：子代理两次执行的结果同时待投, 运行设施：产品与工具显式停止同一个子代理]
---

English | [中文](subagent-lifecycle.zh.md)

## Given

The main agent has dispatched one subagent, and the subagent is idle.

## When

1. The main agent sends a follow-up task; the subagent completes and hands back a result.
2. Send a follow-up task again; while the subagent is executing, the main agent explicitly calls the stop-subagent tool.
3. The stop delivery takes effect; another time, the product's and the tool's stop deliveries target the same subagent at the same time.
4. The main agent itself is stopped; observe the subagent that is still executing.

## Then

- A follow-up is a user message carrying the complete configuration and always waking; the complete snapshot is frozen at dispatch and is not recomputed at delivery.
- A subagent, whether it ended normally or was explicitly stopped, hands back a result exactly once per run, and the stop result states the outcome explicitly.
- The results of two runs of the same subagent are delivered in production order.
- Of two explicit stop requests, the first to arrive winds down and the later one finds the agent idle and only deletes the delivery.
- Stopping the main agent ends only the main agent and the subagent continues; the subagent's result is still delivered normally.

## Glossary

- **Follow-up send**: sending the next task to an existing subagent, reusing its identity and background.
