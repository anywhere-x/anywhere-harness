---
id: subagent-contract
title: The subagent contract - parent-child records, handing back results, role boundaries
proves: [SA-01, SA-02, SA-04, SA-06, SA-08, SA-11, SA-12]
edge: [地基：子代理试图再派遣子代理, 地基：子代理中途发消息后又交回结果]
---

# The subagent contract - parent-child records, handing back results, role boundaries

English | [中文](subagent-contract.zh.md)

## Given

Session `s-1`: the main agent `m` dispatches subagent `c-abc` (definition `explore`). The subagent definitions in the configuration are `explore` (explorer) and `reviewer` (reviewer), each with a description (a purpose description for the model).

## When

1. Dispatch: the main agent writes `tool.dispatched` recording the subagent id; the subagent's `session.created` records the main agent id, the dispatch call id and the template name. The parent-child facts are recorded in the journals of both sides, and the query relation is materialised on the subagent's own view_agent row.
2. The main agent's system prompt presents the definitions using `<available-subagent-templates>` XML, one `<template>` element per definition carrying name, label and description. The model selects a definition by label and description and passes the element's name as template at dispatch. For a follow-up send it calls `ListSubagents` to obtain the ids and states of existing subagents. A definition lacking a description, or with a duplicate name, is rejected at configuration admission.
3. The subagent finishes one run: it sends a result to the main agent by cross-agent delivery, the title stating which subagent it is and how the run ended, and the body being the result.
4. Someone impersonating another party sends a user message to the subagent: rejected — the subagent recognises only its main agent.
5. The subagent tries to dispatch: rejected — it cannot dispatch subagents again.

## Then

- Dispatching does not block: the main agent's dispatch call has only `tool.dispatched` → `tool.ended` (SA-01).
- The parent-child relation is queried directly from the subagent's view_agent row, and the main agent maintains no subagent array (SA-02).
- The result handed back carries the wake flag, and the main agent intakes or wakes per D-02/D-07 (SA-04).
- The subagent list does not contain the main agent itself; display names come from the current effective configuration (SA-06).
- Two role boundaries: the manifest has no dispatch tool, and dispatch is rejected once more (SA-11).
- The definition list is wrapped in `<available-subagent-templates>` with one `<template name="…" label="…">` element per definition; the element's name is the value the model passes as `template`, and no element is named `subagent` (SA-12).
