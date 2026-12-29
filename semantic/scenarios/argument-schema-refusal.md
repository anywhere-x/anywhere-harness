---
id: argument-schema-refusal
title: A schema refusal names the argument that failed
proves: [TL-31, BL-03, BL-07]
---

English | [中文](argument-schema-refusal.zh.md)

<a id="given"></a>

## Given

The main agent's configuration holds one automatic-selection subagent definition. Dispatching a task, the main agent fills in the model, the agent name, the task title and the task body, but leaves out the template name.

<a id="when"></a>

## When

1. The main agent dispatches a subagent with these arguments, the template name missing.
2. The main agent sends a follow-up task to an existing subagent, leaving the task title blank.
3. The main agent dispatches again with the template name added.

<a id="then"></a>

## Then

- Both the dispatch and the follow-up are refused as `invalid_params`, entering neither approval nor dispatch and writing no cross-agent delivery.
- The refusal body first says the arguments do not match the tool's schema, then names the argument path and what was not satisfied, and states that the tool was not dispatched. The model thereby knows which argument to add without re-reading the whole schema.
- The refusal body echoes neither the whole argument set nor the schema.
- The dispatch with the template name added succeeds.

<a id="glossary"></a>

## Glossary

| Term | Meaning |
|---|---|
| Schema | The argument schema of a tool, published to the model |
