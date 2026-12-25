---
id: dispatch-subagent
title: Dispatching a subagent: the call id determines the id, and the delivery creates the subagent
proves: [SA-01, SA-02, SA-03, SA-04, SA-14, O-01, O-03]
edge: [地基：主代理派遣后、子代理创建前崩溃]
---


# Dispatching a subagent: the call id determines the id, and the delivery creates the subagent

English | [中文](dispatch-subagent.zh.md)

## Given

The configuration of main agent `m` carries a subagent definition list: [{name: `explore`, label: explorer}]; the permission rules allow `DispatchSubagent`.

## When

1. The model calls `DispatchSubagent` (template=explore, task="check 3 log files", task_title="check the logs"), with call id `call-77`.
2. The tool socket adjudicates allow and commits `tool.dispatched`; in the same transaction the commit port writes one "create subagent" cross-agent delivery (O-01).
3. The tool ends immediately: the result is `agent_id` and `dispatched`, and no `wait.started` is written for the subagent (SA-01).
4. The delivery takes effect (one transaction): `session.created` is written to the subagent's journal (`parent_agent_id`=m, `parent_call_id`=call-77, `name`=explore), the task is written to the subagent's inbox (a user message, titled "check the logs"), and this delivery is deleted (O-03).
5. The subagent finishes running with `run.ended(completed)`, and returns the result into the main agent's inbox through a cross-agent delivery (message kind = subagent result, carrying wake). The main agent intakes it at its next step boundary.

## Then

- The subagent id = `c-` + the first 12 hex digits of SHA-256 (session id `0x00` `call-77`); the main agent's journal `tool.dispatched.child_agent_id`, the row number of the subagent's `session.created`, and the delivery content agree in all three places (SA-14).
- Replaying the same delivery: the target row already carries the same source key (the delivery id), it is handled as "already taken effect", and only the delivery is deleted — no second subagent is created (O-03).
- Corner case: the main agent crashes after the dispatch and before the delivery takes effect, and the taking-over node retries the delivery, creating exactly one subagent; the id in the main agent's `tool.ended` result is the same as the subagent's actual id (SA-15 rejects the dispatch on conflict and does not change the number).
- The main agent's run does not suspend because of the subagent, and advances as usual to `run.ended`.
