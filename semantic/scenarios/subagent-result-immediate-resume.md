---
id: subagent-result-immediate-resume
title: A subagent result, a midway report and a background-process result release the wait without patrol
proves: [O-05, A-06, W-04, SA-04, SA-13, BP-03, D-07]
edge: [地基：等待中子代理结果或用户消息送到]
---

English | [中文](subagent-result-immediate-resume.zh.md)

## Given

The main agent is waiting on the inbox after dispatching a subagent, and the subagent has not yet handed back a result. Ordinary delivery and inbox observation are both running, and patrol takes no part in this advance.

## When

1. The subagent writes the end row and the result delivery inside the wind-down transaction and commits the outermost transaction successfully; another time the wind-down transaction rolls back before the commit.
2. A subagent result, a midway report, a user message or a background-process outcome arrives in the inbox, the tool side observes content, and the inbox wait ends.
3. When the wait is released before the old advancer releases the execution right, the old advancer, after releasing, re-judges whether to resume.
4. The main agent receives a midway report while idle, or receives a late subagent result after being stopped.

## Then

- After the successful commit the delivery is lit immediately; neither a savepoint release nor a rollback notifies early, and a rolled-back delivery is not sent.
- The main agent resumes and intakes the result without running patrol, ending the original run; the result, the wait end and the tool result each happen only once.
- A background process's notification and registration deletion are still in the same transaction and exactly once; a midway message releases an existing wait, and a midway message that reaches an idle main agent starts a new run, because the producer always sets the wake flag (SA-13); a late result does not restart a stopped agent.
- A hint may be lost and patrol still backstops; the normal path does not wait for one or more patrol rounds.

## Glossary

- Inbox observation: after receiving the hint of a committed state change, re-reading the inbox facts; the blocking module ends the wait on it.
