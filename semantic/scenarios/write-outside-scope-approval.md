---
id: write-outside-scope-approval
title: A write outside the scope enters approval rather than a direct denial under the three dispositions
proves: [PM-22, PM-24]
edge: [工具与权限：规则数组为空、写操作在 `write.allow` 之外, 工具与权限：`ai_review` 且人在场，拿不准的写入]
---

# A write outside the scope enters approval rather than a direct denial under the three dispositions

English | [中文](write-outside-scope-approval.zh.md)

## Given

A local device (`type: "local"`) is bound to the workspace; the permissions are the `workspace_default` preset, and `write.allow` contains `{workspace}` and `{tmp}`. The local runtime reports the named directory facts on the Ready frame (DV-27), so `{tmp}` can be expanded.

## When

1. Configuration A: `presence=attended`, `attitude=cautious`. The model calls `Write` on an absolute path outside the workspace.
2. Configuration B: `attitude=ai_review` with `permission.reviewer` carrying a valid deadline. The same call.
3. Configuration C: `presence=unattended`, `attitude=cautious`. The same call.

## Then

- A: the call suspends as `Ask { reviewer: User }`, waiting for human approval; after approval the write completes, and on a denial it ends as denied (the present-cautious row of PM-24).
- B: the call is handed to the AI reviewer and suspends as `Ask { reviewer: Ai }`; it is no longer kept out of approval because "a write-scope entry cannot be expanded" (the ai_review row of PM-24).
- C: with no approver present, it is denied with the disposition wording (the absent row of PM-24).
- None of the three cases any longer shows the flat denial "Writing requires an explicit permission rule or a matching write scope.": out of scope is "unsure" (PM-22), not "deny".
- The approval facts of the local device come from the directory facts snapshot of the Ready frame, and `MISSING_FACTS` is no longer reported.

## Glossary

- **Unsure** means the decision result when the path is in neither deny nor allow; the disposition table decides whether to ask a person, do it directly or deny.
- **Disposition table** means the final action PM-24 gives by the combination of `presence` and `attitude`.
