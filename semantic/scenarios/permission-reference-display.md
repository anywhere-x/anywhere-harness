---
id: permission-reference-display
title: A subagent's preset expansion passes the parent-ceiling check and keeps the echo fields
proves: [PM-25, PM-26, PM-28, CF-11, SV-09]
edge: [工具与权限：子代理引用已定义预设，展开并合并显式片段后的范围超出父权限, 工具与权限：只更换 `name`、不更换预设或规则, 工具与权限：权限配置持久化后重载或经公开读面返回]
---

# A subagent's preset expansion passes the parent-ceiling check and keeps the echo fields

English | [中文](permission-reference-display.zh.md)

## Given

The parent agent has an explicit write scope and deny rules. The product selects a defined preset for the subagent, narrows it to the parent's scope with explicit fragments where necessary, and provides its own permission display name.

## When

1. Load the request configuration containing the subagent definition, then dispatch a subagent once.
2. Read the configuration and the agent status snapshot, then decide the same set of operations inside and outside the parent's scope and hitting the parent's deny; separately submit a candidate that still exceeds the parent's scope after expansion and merging.
3. Modify only the permission display name and repeat the comparison; save the configuration and read it again after a reload.

## Then

- The preset reference is legal and expanded in full, and the parent's deny and the disposition switches are still effective; a legal narrowed configuration is accepted, and a widened configuration is rejected pointing at the actual field, not because a preset field is present (PM-25, PM-26).
- The configuration and the public read surface keep the preset reference and the permission display name the product declared; the display name may be entirely unrelated to any engine preset; it cannot grant permissions or change the decision (PM-28, SV-09).
- Normalisation, persistence and reloading lose neither field, and add no second persisted permission structure for this (CF-11, PM-28).

## Glossary

- **Permission display name**: metadata by which the product identifies and echoes a mode; it takes no part in the permission calculation.
- **Parent ceiling**: the restriction the parent agent's effective structure imposes at dispatch; a child candidate MUST satisfy it at the same time.
