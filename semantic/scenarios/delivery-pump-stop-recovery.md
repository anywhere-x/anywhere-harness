---
id: delivery-pump-stop-recovery
title: After the main agent stops the subagent completes on its own, and explicit single-subagent stop and patrol recovery stay timely
proves: [W-09, O-05, P-02, S-06, SA-04, D-07]
edge: [地基：投递泵正在投一条创建子代理的投递时，用户按下停止, 地基：停止主代理时子代理仍在执行或挂起, 运行设施：泵正在投一条创建子代理的投递时，用户按下停止, 运行设施：提交成功、但这一下点亮没做成（提交方随即崩溃、后台执行者没起来）]
---

English | [中文](delivery-pump-stop-recovery.zh.md)

## Given

The main agent dispatches a subagent and the subagent is running; the main agent waits for the result. Another session commits a dispatch, and lighting the background delivery executor fails.

## When

1. The user stops the main agent, then lets the subagent complete normally.
2. Check the main agent after the result arrives and after patrol; the user then sends another message.
3. Another time, after stopping the main agent the product explicitly stops the subagent, and repeats the request.
4. Run patrol on the session whose lighting failed, then run patrol once more.

## Then

- Stopping the main agent does not change the subagent's execution right, and writes no subagent-stop delivery or hint; the subagent continues and completes normally.
- The subagent's result enters the main agent's inbox exactly once, and neither machine delivery nor patrol wakes the interrupted main agent; the next user message starts a new run and intakes the result.
- An explicit single-subagent stop ends the subagent and releases the execution right in time; the stopped result is still returned exactly once, and the interrupted main agent is still not woken.
- The delivery pump does not wait for the target to run a whole round; when lighting fails the dispatch fact and the delivery are still there, patrol recovers, and nothing is created or delivered twice.

## Glossary

- **Delivery pump**: the background executor that drives cross-agent delivery after the commit; it only delivers and does not run the target agent synchronously.
