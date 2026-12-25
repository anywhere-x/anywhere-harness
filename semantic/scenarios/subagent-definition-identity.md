---
id: subagent-definition-identity
title: Subagent definitions and identity - a name not in the list, changing a label, two instances of one definition told apart by id
proves: [SA-03, SA-06, CF-11]
edge: [地基：派遣的模板名不在子代理定义列表里, 地基：改了某个定义的 label, 地基：同一个定义同时派出两个子代理]
---

# Subagent definitions and identity - a name not in the list, changing a label, two instances of one definition told apart by id

English | [中文](subagent-definition-identity.zh.md)

## Given

Reproduced with a real engine process and a scripted model service. Main agent `m`, with `researcher` in the definition list.

## When

1. The template name written at dispatch is not in the subagent definition list: rejected before dispatch (SA-03) — the list is a whitelist, and an undefined name never reaches execution.
2. A definition's label is changed: from the next step on, the context and the subagent panel both display the new name; subagents already running are unaffected (CF-11, SA-06).
3. Two subagents of the same definition are dispatched at the same time: both display the same label and are told apart by their own subagent ids (CF-11, SA-06) — display names can collide, identities cannot.

## Then

- An undefined name is rejected before dispatch (SA-03).
- A label is display information: renaming affects only later display (SA-06).
- A same name is not ambiguous: the id is the unique identity (SA-06).

## Glossary

- **label**: the display name on a subagent definition; the same label may be shared by several subagents.
