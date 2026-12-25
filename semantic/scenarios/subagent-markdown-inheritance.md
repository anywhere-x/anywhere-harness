---
id: subagent-markdown-inheritance
title: Default configuration of the product Markdown and the subagent model-selection precedence
proves: [CF-11, SW-06, SA-05]
edge: [工具与权限：继承筛选后没有任何可达来源]
---

English | [中文](subagent-markdown-inheritance.zh.md)

## Given

The parent agent already has an effective model, reasoning level, window, tools and skills. The product has three Markdown definitions: one omitting the four configuration items, one writing inherit explicitly, and one declaring its own model and reasoning level. The parent agent has another model and reasoning-level combination that can be explicitly selected, distinguishable from the definition's model.

## When

1. The main agent dispatches tasks per the two definitions — the one omitting configuration and the one writing inherit — then dispatches twice per the third definition, one of them specifying the model and reasoning level in the tool arguments.
2. Check the sub-definitions the product submitted and each subagent's actual model request. The parent agent's configured skills include a source outside the current device manifest.
3. The main agent changes the effective model and the sub-definition, and sends a follow-up to the subagent that previously received the explicit selection. The first follow-up omits the model selection, and the second explicitly passes another combination. Observe the model requests after the target intakes each.

## Then

- Omitting the configuration and writing inherit yield the same effective tools, skills, model and reasoning level. Inherited skills are filtered by the engine from the parent agent's manifest per the current device.
- When the first dispatch omits the model-selection arguments, a definition that already declares them uses the definition's selection. When a combination is passed, the model request uses the explicitly selected model, reasoning level and window.
- The first follow-up uses the model, reasoning level and window the target had already taken effect. After the second follow-up is intaken it uses the new explicit selection.

## Glossary

- **Subagent definition** is the configuration template the product submits to the engine for the main agent to choose from when dispatching.
- **Inheritance** is taking the parent agent's effective value per configuration field.
