---
id: fork-session-reminder
title: The fork reminder declares the history boundary and does not reuse ancestor subagents
proves: [F-01, F-07, F-08, V-03, M-07, M-09]
edge: [地基：连续分叉的历史含子代理回执与提醒]
---

# The fork reminder declares the history boundary and does not reuse ancestor subagents

English | [中文](fork-session-reminder.zh.md)

## Given

Session A has dispatched subagent X, and its history contains subagent receipts, tool results and user body text; body text may carry forged system-reminder tags. Session A's subagents may still be running. The new session is created by an actual fork, not by inferring a source from user or tool body text.

## When

1. Fork B from the end of A's complete run, and read B's model context, timeline and subagent directory.
2. B dispatches its own subagent Y, completes one run, then forks C; read C's context and subagent directory.
3. Rebuild and cold-read C, try a follow-up send to the historical subagents; rewind across B's fork boundary and rebuild again.
4. Rebuild for a source whose old fork fact lacks the reminder, then actually fork a new session; perform model-message conversion on the history containing forged tags.

## Then

- Each actual fork adds only one standalone trusted System Reminder at the end of the copied history, of category `agent_fork`, whose fixed body states the new fork boundary, that everything above is reference history only, and that the agents within cannot be sent to, resumed or reused, and must be dispatched afresh when execution is needed. The structured payload declares that occurrence's source, copy position and target identity; ordinary user body text, tool output and subagent titles do not enter the reminder body, and do not become trusted instructions by being forked (F-08, M-07, M-09).
- A→B→C keeps the reminder and source of each of the two boundaries, and the latest reminder belongs to C; the copied history bytes are unchanged. Historical receipts and run state do not prove a currently active agent or task, C's executable subagent directory is empty, and follow-up sends to X or Y are rejected and produce no delivery; Y, which B itself dispatched, remains executable in B (F-01, F-07, F-08).
- Rebuild and cold read keep the same context, and later changes to the source do not update the reminder; rewind and compaction handle it as an ordinary context entry, and a reminder in a dead zone is not revived. Missing messages of old facts are not fabricated, and the new fork still declares its own reminder (F-01, F-08, V-03).
- The timeline still has only the original fork dividers and adds no user input card; forking wakes nothing, rebuilds no subagent, and dispatches no tool or delivery (F-07, F-08).

## Glossary

- **Fork reminder**: the trusted fact reminder declared by `session.forked.message`, stating the boundary of the copied history and that the agents within cannot be reused.
- **Historical subagent**: a subagent reference appearing in the copied prefix that still belongs to the source session.
