---
id: execution-workers-idempotent-config
title: Replaying a numbered hint and changing the process change neither message idempotency nor in-step configuration
proves: [EW-02, CF-03, CF-04, IB-03, PM-06, S-01, S-03, S-07]
edge: [运行设施：派发提示重复丢失或排队期间状态改变, 运行设施：换进程时有新配置和已批准或已派发工具]
---

English | [中文](execution-workers-idempotent-config.zh.md)

## Given

The same deployment has several execution workers. An agent has already started a group of tool calls: finished calls, approved but not yet dispatched calls, dispatched calls lacking results, and in addition an approval or tool wait not yet answered. The original step's configuration A and the later-committed configuration B use different models and permissions, and B tightens the permissions of later calls.

## When

1. The product sends a message repeatedly with the same request id and the same complete configuration, then sends a different body or configuration under that id; duplicate, reorder and delay the dispatch hints of the same agent, and lose the hint of another agent that needs advancing.
2. Commit configuration B before the first agent resumes claiming, and change the execution worker advancing it; keep the other agent's hint lost, and let ordinary patrol find the work.
3. Answer the still-unresolved approvals and waits, let the original open step finish, then enter the next step; deliver a late result after a tool call has already ended.
4. Let another agent with a queued hint finish normally first, then release its old hint.

## Then

- A repeated request is saved and intaken only once, and the same id with different content is rejected explicitly; duplicated and reordered hints produce no parallel legitimate advancers, and work whose hint was lost is advanced by ordinary patrol without requiring the user to resend.
- After changing the execution worker the same run and the same open step continue; finished calls are not run again, approved calls are dispatched for the first time using the original approval snapshot, and dispatched calls with no pending block record result unknown only once and do not automatically resend the side effect. Approvals or tool waits still unresolved stay as they are, and a wait that already has an answer reuses the answer.
- The remaining calls of the original step continue with configuration A and the original permissions; configuration B takes effect after being intaken in the next step, and later models and permissions run per B. An old configuration seen while queued MUST NOT override the current persisted configuration, and MUST NOT let B rewrite the open step early.
- A late result of a finished call is discarded; a run that has already ended is not resurrected by an old hint, and runs are not created or ended twice.

## Glossary

- **Numbered hint**: a notice that only says which session and agent need checking; it carries no executable configuration snapshot.
- **Open step**: a logical step that has started and not yet ended; when resumed it continues using its original configuration and already-persisted facts.
