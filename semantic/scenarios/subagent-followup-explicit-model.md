---
id: subagent-followup-explicit-model
title: On takeover the subagent closes the original step, and applies the explicit model selection when the follow-up is intaken
proves: [SA-05, CF-11, CF-03, BL-05]
edge: [地基：主代理更新子代理定义的模型选择后续发, 地基：续发显式选模后紧接无选模续发, 工具与权限：续发提供未知模型或该模型不支持的档位]
---

English | [中文](subagent-followup-explicit-model.zh.md)

## Given

The subagent selected model A at dispatch, the current step has called model A, and it has stopped at a tool approval.

## When

1. The main agent updates the model catalogue, first tries to send a follow-up with an unknown model and an invalid reasoning level, then sends a follow-up task with model B and a reasoning-level combination.
2. The main agent changes the model policy in the subagent definition, then sends a follow-up task that specifies neither model nor reasoning level. The two valid tasks stay queued for now.
3. Restart the engine and approve the current step's tool call; the subagent then intakes the two tasks and continues executing.

## Then

- The unknown model and the invalid reasoning level are rejected before the approval and the dispatch.
- After takeover it first closes the original step's tool call, then intakes the two tasks in order.
- The explicit selection carries the complete model definition, the explicitly specified reasoning level and window. The later task omits the model-selection configuration update. The subagent's next model request goes to B's address, and the persisted configuration records B's identity and window.

## Glossary

- **Model catalogue** is the list of model definitions in the main agent's configuration available for selection by new dispatches.
