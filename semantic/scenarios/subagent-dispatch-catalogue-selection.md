---
id: subagent-dispatch-catalogue-selection
title: Dispatching freezes the subagent's model and tier, and a follow-up reuses the original choice
proves: [CF-11, CF-19, CF-22, CF-23, SA-02, SA-04]
---

English | [中文](subagent-dispatch-catalogue-selection.zh.md)

## Given

The main agent submits a model catalogue containing the main model and a subagent model supporting two tiers. The subagent definition designates one of the tiers.

## When

1. The main agent reads the model catalogue from the initialisation model reminder, dispatches the task with the subagent definition and copies a model-and-tier combination from the catalogue. The model id without a level is also attempted. The product reads the same context detail.
2. The subagent is awaited to complete the task, and the subagent state is read. The main agent intakes the subagent's result.
3. The main agent submits a new catalogue and definitions, removing the original subagent model, then sends a follow-up task to the original subagent.

## Then

- The main agent's `model_init` reminder lists in Markdown the names, purposes and the combinations that can be passed directly as `model`, and the context detail shows the same reminder. The dispatch tool declaration publishes only the parameter shape; model endpoints, credentials and request parameters stay in the execution layer.
- The subagent uses its own system prompt and model reminder. After the main agent applies the new catalogue, the `model_switch` reminder lists the options available at the time, even if the main agent still calls the original model.
- A valid dispatch uses the model and tier the combination designates. Omitting the level selects the entry's declared default level. The echo keeps the corresponding model identity and tier.
- The subagent submits a completed outcome, and the main agent intakes the result exactly once.
- The follow-up still uses the original subagent's model, tier and context window, and the second task also completes.

## Glossary

| Term | Meaning |
|---|---|
| Model catalogue | The model definitions the parent session has committed, for selection at dispatch |
| Follow-up | Sending a subsequent task to an already dispatched subagent |
