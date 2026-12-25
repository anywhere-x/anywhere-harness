---
id: permission-three-layers
title: A preset expands into the same set of keys, and a subagent can only tighten
proves: [PM-20, PM-24, PM-25, PM-26, PM-27, RV-01]
edge: [工具与权限：只读子代理要写文件，主代理是 `proceed`, 工具与权限：只读子代理要写文件，主代理是 `cautious` 且在场, 工具与权限：子代理定义里写了 `attitude` 或 `allow` 规则, 工具与权限：选了 `workspace_default` 又把 `attitude` 改成 `ai_review`，没写 `description`, 工具与权限：态度 `ai_review`，没写 `reviewer`, 工具与权限：主代理没有 `preset` 且完整权限缺少开关、写范围或说明]
---

# A preset expands into the same set of keys, and a subagent can only tighten

English | [中文](permission-three-layers.zh.md)

## Given

Reproduce with a real engine process and a scripted model service. The main agent chooses a preset, with the group name being the workspace-default group.

## When

1. The engine expands the group name into presence, attitude, paths, rules and a one-sentence permission description. The write scope is the placeholders of the workspace path and the temporary directory; the placeholders enter the journal as is, and are expanded by the current device only at decision time. The product additionally writes keys such as switches or paths, and the explicit values override the expanded values; the rule array is appended and keeps the preset rules, neither replacing nor dropping the existing ask/deny.
2. This group is chosen, the attitude is then changed to AI review, and yet no permission description is written: loading is rejected. Having changed presence, attitude or paths, the description MUST be written yourself. Only appending rules needs no rewriting. The attitude is AI review but no reviewer is written (which model, how long to wait): likewise rejected at load, with no falling back to cautious or proceed. A reviewer is written when the attitude is not AI review: no error, and not used.
3. When no preset is written, presence, attitude, write scope and permission description MUST be written in full, otherwise loading is rejected.
4. A subagent definition writes an attitude or writes `allow` rules directly: loading is rejected with the field pointed out. A legal subagent definition may reference a preset and carry a permission display name and explicit paths / deny-or-ask rules / description; after the preset is fully expanded it is merged with the explicit fragments, and if after expanding and merging it still exceeds the parent ceiling, the specific widening field is pointed out and it is rejected, not rejected because of the preset reference itself.
5. At dispatch it is merged and frozen once: the write scope MUST first pass the parent-scope subset check before the subagent's declared value is used, the denial lists are unioned, and both the parent rules and the subagent's restrictions are kept; the presence, attitude and reviewer configuration inherit the parent's actual values. Normalisation and the public configuration keep the preset reference and the permission display name, adding no second persisted permission structure. Afterwards, when the parent permissions change, an already dispatched subagent is unchanged.
6. A read-only subagent wants to write a file: the decision is unsure. If the main agent is proceed, it is done directly; if the main agent is cautious and present, the person is asked. The disposition uses the main agent's switches copied verbatim, and the decision uses the merged permissions.

## Then

- A preset is an abbreviation of the same set of keys. Explicit keys such as switches or paths override the expanded values, and the rule array is only appended and never replaced, so the preset's ask/deny are kept; it is not another set of semantics.
- Changing the meaning without writing a permission description is rejected at load. An attitude of AI review without a reviewer written is likewise rejected at load.
- A subagent can only tighten the effective permissions; the preset reference may still be chosen and kept for echo; the parent's denials or the parent's disposition state cannot be dropped through a preset. Decision and disposition are two stages: the decision does not look at the switches, and the disposition does not look at this call's content again.

## Glossary

- **Preset** means an abbreviation of a locked set of presence, attitude, paths, rules and description in the engine.
- **Permission description** means a one-sentence note for the model saying what this permission means.
- **Reviewer** means the model and timeout that MUST be written when the attitude is AI review; when not written, loading is rejected.
- **Tighten** means the effective permissions are bound by the parent ceiling; a parent denial cannot be removed, and a subagent's restrictions can only make the judgement stricter.
