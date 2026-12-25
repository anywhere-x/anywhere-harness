---
id: resume-send-prefix
title: The fork boundary of a follow-up - a subagent dispatched in the prefix is rejected as nonexistent
proves: [BL-05, BL-07, F-07]
edge: [工具与权限：续发的目标在分叉前缀里派遣过、新会话里不存在]
---

# The fork boundary of a follow-up - a subagent dispatched in the prefix is rejected as nonexistent

English | [中文](resume-send-prefix.zh.md)

## Given

Reproduce with a real engine process plus a scripted model service.
Session `s-a` has dispatched a subagent; a new session `s-b` is forked from its prefix, and inside `s-b` a follow-up message
is sent to that subagent id from the prefix.

## When

1. The follow-up's target appeared in the prefix but does not exist in the new session: rejected before dispatch,
   `agent_not_found` (BL-05, BL-07) — the dispatch record in the prefix is historical fact,
   not a live subagent.
2. Subagents are not copied with a fork: the result goes back only to the source session (F-07).

## Then

- The new session's set of subagents starts from zero; historical ids are not revived (BL-07, F-07).

## Glossary

- **Follow-up**: the tool that appends a message to an existing subagent to make it keep running.
