---
id: delegation-inflight-boundaries
title: The visible state before subagent registration and before result delivery
proves: [A-07, SA-02, SA-04, SA-06, V-20, BL-22]
edge: [地基：刚派出子代理、子代理还没登记时就调用 `WaitMailbox`, 地基：子代理刚跑完、交回结果的投递还没生效就调用 `WaitMailbox`, 地基：派遣之后、子代理登记之前查子代理列表或快照, 工具与权限：刚派出子代理就调用 `WaitMailbox`（子代理还没登记）]
---

English | [中文](delegation-inflight-boundaries.zh.md)

## Given

The main agent has dispatched a subagent and the creation delivery is still in flight; another subagent has already finished running and its result delivery has not yet arrived.

## When

1. While the creation delivery has not yet taken effect, look at the subagent list and the snapshot, and call the inbox wait.
2. Another time, leave only the return-result delivery of the finished subagent, and call the inbox wait before the result arrives.

## Then

- The unregistered subagent still shows as "dispatched, not yet registered", carrying the same subagent id and dispatch call id.
- Both in-flight windows genuinely start the inbox wait, neither mis-reporting that there is no message source nor generating a message body early.
- The subagent is not registered early, and the finished subagent is not fabricated as running.

## Glossary

- **In-flight delivery**: a cross-agent action already recorded persistently but not yet taken effect on the receiving side.
