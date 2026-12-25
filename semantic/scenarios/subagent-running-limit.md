---
id: subagent-running-limit
title: When active subagents are at the cap, new tasks are rejected and existing activity continues
proves: [SA-16]
edge: [地基：运行名额已满时首次派遣与续发, 地基：子代理挂起与恢复竞争名额, 地基：多个节点与启动恢复竞争同一会话名额]
---

# When active subagents are at the cap, new tasks are rejected and existing activity continues

English | [中文](subagent-running-limit.zh.md)

## Given

The main agent has already read the complete configuration, with top-level `max_running_subagents` being 1. The session has idle, running and waiting subagents, and messages may still be in delivery or in the inbox.

## When

1. The main agent dispatches several tasks in a row, continuing to dispatch before the first delivery has arrived; when at the cap it sends a follow-up to an idle subagent and appends several messages to an active subagent.
2. A subagent waits for the inbox, an approval or an external tool result and releases the execution lease; the main agent dispatches again. After the subagent completes, fails or is stopped and has no newly accepted task, the main agent dispatches again.
3. Several messages for the same subagent enter delivery, the inbox and execution one after another; the completed idle subagent remains in the list. The main agent lowers the cap, then appends messages to an existing active subagent and dispatches a new subagent.
4. Several executors contend for the same execution lease, each advancing a different accepted subagent; suspension resumption, patrol and single startup recovery continue the original runs.
5. The field is omitted or written as null, and the subagent's historical configuration and other sessions' configurations are modified, checking whether a new task is accepted.

## Then

- The cap is a positive safe integer or null, and omitted means unlimited; the main agent's currently read configuration is authoritative, and the main agent and other sessions are not counted in this session's activity count.
- Running includes waiting and suspension; a create/follow-up not yet delivered and an unread waking user task also count as accepted work, each subagent counted once; a completed, idle subagent with no new task is not counted.
- When the active count is greater than or equal to the cap, a new dispatch and a follow-up to an inactive subagent receive a retryable subagent_capacity_exceeded, the error containing current, limit, retryable and a try-again-later explanation; the rejection produces no subagent, inbox or delivery side effect. Appending messages to an active subagent is always allowed.
- A subagent with no new task after a successful, failed or stopped terminal releases its activity slot; lowering the cap does not terminate accepted work. The lease provides mutual exclusion only on the same target and does not restrict different subagents; suspension resumption, patrol and single recovery no longer queue because of the activity cap.

## Glossary

| Term | Meaning |
|---|---|
| Active subagent | A subagent with a run not yet terminal, or with an accepted in-flight or unread user task |
| Activity cap | The session entry limit checked only on a new dispatch or a follow-up to an inactive subagent |
