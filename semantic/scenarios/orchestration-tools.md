---
id: orchestration-tools
title: Orchestration tools — dispatch, follow-up, stop, view
proves: [BL-01, BL-02, BL-03, BL-05, BL-07, BL-09, BL-10, BL-18, BL-20]
edge: [工具与权限：派遣的模板名不在列表里, 工具与权限：续发的目标在分叉前缀里派遣过、新会话里不存在]
---

# Orchestration tools — dispatch, follow-up, stop, view

English | [中文](orchestration-tools.zh.md)

## Given

Session `s-1` with main agent `m`; the subagent definition list of the effective configuration contains `explore` and `reviewer`.

## When

1. The model calls `DispatchSubagent` (template=explore, task=check the logs).
   The engine validates the template name, derives the subagent id, writes `tool.dispatched`, writes one cross-agent delivery creating the subagent in the same transaction as it, and immediately ends with `tool.ended`, returning `agent_id` and `dispatched`.
2. The model calls `SendSubagentMessage` to follow up with it: one follow-up delivery is written, and `sent` is returned.
3. The model calls `StopSubagent`: target running → a stop delivery is written, returning `stopping`;
   target idle → returns `idle` successfully at once, writing no delivery.
4. The model calls `ListSubagents` / `SubagentStatus` to view: read-only, changing no agent.

## Then

- Dispatch does not block: the call ends at once, and the subagent advances elsewhere (BL-02).
- A template name not in the list, a missing required argument, or a derived id colliding are all rejected before dispatch with the reason stated (BL-01, BL-03).
- When the target of a follow-up or a stop does not exist, it is rejected as `agent_not_found` (BL-05, BL-07).
- A subagent cannot reach dispatch, follow-up or stop (already trimmed from the manifest, and validated once more at dispatch) (BL-09).
- The viewing tools read only the committed latest work rounds and the Todo state; the summary is redacted first and then trimmed; it carries no raw arguments, commands, thinking or tool result bodies (BL-18, BL-20).
