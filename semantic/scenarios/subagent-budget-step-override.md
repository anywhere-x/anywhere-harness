---
id: subagent-budget-step-override
title: A subagent definition writes its own step cap - only the written key is overridden, the rest inherits from the main agent
proves: [CF-11, K-14]
edge: [地基：子代理定义的 `budget.max_steps = 20`、主代理是 500]
---

English | [中文](subagent-budget-step-override.zh.md)

## Given

The main agent's budget is `max_steps = 500`, `max_wall_s = 777`. Among the main agent's subagent definitions, one definition writes only `budget.max_steps = 20` and does not write `max_wall_s`. The scripted model makes every agent emit, each turn, only one tool call that will be rejected, never ending on its own.

## When

1. A subagent of this definition is created by an actual dispatch, and its persisted complete configuration is read.
2. The subagent is made to run until the budget stops it; the main agent stays still.
3. The run facts of the dispatched subagent and of the main agent are compared.

## Then

- The budget in the subagent's persisted configuration is `max_steps = 20`, `max_wall_s = 777`: the written key is overridden, the unwritten keys inherit the main agent's values at the time, and the main agent's own configuration is not modified.
- Each of the subagent's 20 steps runs to completion and leaves a record, after which the 21st step does not begin; its run winds down as "completed", the end reason stating that the step cap was reached, not a model error.
- The main agent's step cap is still 500: the steps the subagent used are not counted against the main agent, and the main agent's budget is unaffected.

## Glossary

- **Step cap**: the maximum number of logical steps allowed in one run; on reaching it, it stops and cannot be vetoed.
- **Persisted configuration**: the complete configuration generated from the main agent's configuration and the definition when the subagent is dispatched, and saved with the journal.
