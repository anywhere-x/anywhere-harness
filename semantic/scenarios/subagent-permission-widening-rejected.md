---
id: subagent-permission-widening-rejected
title: When a subagent's permissions are wider than the main agent's, it is rejected by the concrete field, and no subagent is created
proves: [CF-11, PM-25, PM-28]
edge: [地基：子代理定义的 `permission` 展开并合并显式片段后仍比主代理宽（如写轴更大）]
---

# When a subagent's permissions are wider than the main agent's, it is rejected by the concrete field, and no subagent is created

English | [中文](subagent-permission-widening-rejected.zh.md)

## Given

Reproduce with a real engine process plus a scripted model service. The main agent uses the preset `workspace_default`, and its write scope is
`{workspace}` and `{tmp}`. The product has declared subagent definitions in the request configuration, and the model calls `DispatchSubagent` to dispatch them.
Comparison uses the placeholder text, not expanded into real directories first.

## When

1. The model dispatches one subagent definition whose write scope is written as `{workspace}-old`, carrying a legal permission preset reference, permission display name and description.
2. The model dispatches another subagent definition whose write scope is written as `{workspace}/src`, likewise carrying a permission preset reference and a permission display name.

## Then

- The first step is rejected: this dispatch call's result is failure, pointing at the widening field `permission.paths.write.allow`, and the rejection is not stated as
  an illegal permission preset reference (PM-25). This call is not dispatched, the journal has no subagent creation, and this subagent does not exist (CF-11).
- The second step is accepted: `{workspace}/src` lies under the directory of the main agent's `{workspace}`, which counts as a narrowing. The permissions the created subagent reads
  keep the declared permission preset reference and permission display name, the write scope is exactly the declared `{workspace}/src`, and presence and attitude follow the main agent's values
  (PM-25, PM-28, CF-11).

## Glossary

- **Parent ceiling**: the restriction the main agent's effective permissions impose at dispatch; a child candidate MUST NOT widen it.
- **Narrowing**: every path of the subagent is the same as one of the main agent's, or lies under the directory of one of the main agent's.
- **Permission preset reference**: `permission.preset`, the reference that looks up a preset the engine has declared and expands it in full, kept for echo.
- **Permission display name**: `permission.name`, a product mode tag, passed through and echoed as is, taking no part in the permission calculation.
