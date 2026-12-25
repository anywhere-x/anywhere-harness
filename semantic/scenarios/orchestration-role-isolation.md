---
id: orchestration-role-isolation
title: Orchestration tools are isolated by role, and the interim report and this turn's result keep their kinds
proves: [TL-03, BL-09, BL-15, BL-16, BL-21, M-07, V-23, SV-08]
edge: [工具与权限：子代理的清单里混入查看列表或查看进展工具, 工具与权限：中途汇报和本轮结果的标题、正文相同]
---

# Orchestration tools are isolated by role, and the interim report and this turn's result keep their kinds

English | [中文](orchestration-role-isolation.zh.md)

## Given

The same session has a main agent and two subagents. The permission rules cover both direct allow and needing user approval.

## When

1. Generate tool manifests for the main agent and the subagents respectively.
2. Mix main-agent-only tools into a subagent's manifest, and try to dispatch, send a follow-up, stop, list, and view the progress of the main agent or a sibling agent.
3. Mix the tool for messaging the main agent into the main agent's manifest and call it.
4. A subagent first sends an interim report and, when the turn ends, sends back the result; the two messages use the same title and body.
5. The main agent intakes the two messages, then rebuilds the views.

## Then

- The main agent has only the six orchestration tools, without `SendParentMessage`; a subagent has only `WaitMailbox` and `SendParentMessage`.
- Tool calls whose role does not match are all rejected with `invalid_params`; an allow rule or an approval rule MUST NOT cross the role boundary, and no dispatch row, approval or cross-agent delivery appears.
- Viewing a subagent that does not exist is rejected with `agent_not_found` before dispatch.
- The interim report's kind is `subagent_message`, and this turn's result's kind is `subagent_result`; the same title and body still do not mix up the kinds.
- The reminder in the parent model's context keeps the original kind, the original message title and the original text; the inbox message card on the parent timeline keeps the original kind and envelope metadata: `subagent_message` shows this message's title and body as is, `subagent_result` likewise shows the delivered body as is and its `title` is this turn's task title; the subagent directory's `result_preview` is still the redacted final answer on the subagent's timeline; the result is the same after the views are rebuilt. The product may use the same rendering, or distinguish by kind on its own.

## Glossary

- **Interim report**: a message a subagent sends on its own initiative; it does not mean the turn has ended, nor does it declare that the subagent is still running at intake.
- **This turn's result**: the message sent back automatically after a subagent's turn of execution ends.
