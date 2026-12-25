---
id: subagent-directory-model
title: The subagent list shows each subagent's currently effective model
proves: [BL-23, CF-23]
edge: [工具与权限：续发改选后读取子代理列表]
---

English | [中文](subagent-directory-model.zh.md)

## Given

The main agent has dispatched three subagents by different model-selection rules: one with a fixed model, one inheriting the main agent and fixed, and one with automatic selection. There is also an identity just dispatched but not yet created.

## When

1. After each of the three subagents has completed its first task, the main agent reads the subagent list.
2. The main agent sends a follow-up to the automatically selected subagent and changes the selection to another model and reasoning level, and reads the list again after it intakes the new task.
3. The main agent sends a follow-up without passing a model, and reads the list again.

## Then

- Every created subagent carries its own currently effective model: the product model identity, the model name and the reasoning level. The fixed and inheriting subagents show the selection locked at the first dispatch, and the automatic subagent shows the selection the main agent made at dispatch.
- An identity not yet created has no effective model yet, and that field is empty.
- After a follow-up's changed selection is intaken, only this subagent's model changes to the new selection; a follow-up without a model does not change it.
- The list gives only the model identity, not the protocol, address, key or request parameters.
