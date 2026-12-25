---
id: config-budget-fallback
title: Unknown budget keys are rejected - the main budget and a subagent definition's budget go through the same validation
proves: [CF-01, CF-11]
edge: [地基：`budget` 里写了两项之外的键（含已移除的 `max_tokens` / `max_cost_usd`）, 地基：子代理定义里写了 `budget` 两项之外的键]
---

# Unknown budget keys are rejected - the main budget and a subagent definition's budget go through the same validation

English | [中文](config-budget-fallback.zh.md)

## Given

Reproduced with a real engine process and a scripted model service. The product has already given this agent a legal configuration, and afterwards every request still carries a complete one as before.

## When

1. The request configuration's main `budget` contains a key other than the two (including the removed `max_tokens` / `max_cost_usd`): this request is rejected at load, pointing out which key in the budget is not recognised, entering neither the inbox nor the journal (CF-01).
2. A subagent definition contains a key in `budget` other than the two: likewise rejected at load, pointing out which key in which subagent definition's budget, the same validation as the main budget (CF-11).
3. The misspelled keys are changed back to `max_steps` / `max_wall_s` (including an explicit `null` and omitting the whole section): the request is accepted as usual, and the budget takes effect by the existing default and inheritance rules (CF-01, CF-11).

## Then

- A misspelled configuration key buys a load error, not a silent default (CF-01).
- The main budget and the subagent budget have the same key set: both recognise only `max_steps` and `max_wall_s`, and on rejection both point out the position and the key name (CF-01, CF-11).
- A rejected request does not change the agent's existing effective configuration; in an accepted request, an explicit `null` and an omitted budget are still handled by the existing rules, unchanged by this validation (CF-01, CF-11).

## Glossary

- **The two budget items**: the two caps, steps (`max_steps`) and wall clock (`max_wall_s`); the configuration recognises only these two keys.
