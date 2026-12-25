---
id: environment-notice
title: Environment reminders - baseline, model switch, device switch, tool-source failure and recovery
proves: [CF-19, R-10, R-11]
---

# Environment reminders - baseline, model switch, device switch, tool-source failure and recovery

English | [中文](environment-notice.zh.md)

## Given

Session `s-71`, main agent `m`, with the environment reminder (`source=environment`) registered in the assembly's producer list. Reproduced with a real engine process and a scripted model service.

## When

1. **Baseline**: at the first step boundary there is no `environment` key in tool state — inject the baseline (`model_init`, `permission_init`, `workspace_init`), and write the snapshot into the `environment` key at the same time. From the first step the model can already see which model it is, which permissions it has and which device it is on.
2. **Model switch**: mid-run the user switches the model (the next user message carries the new configuration); at the next step boundary after the intake takes effect, the snapshot comparison finds a model-identity difference and injects `model_switch` (with the original model). When this step asks the model, the new model already knows it is the new model.
3. **Work-position switch**: the step-k model request is in progress, and the product submits a configuration selecting another workspace. That step's tools still execute in the original workspace. Step k+1 intakes the configuration, and the `workspace_switch` in the model request sits after the previous tool result.
4. **Tool-source failure and recovery**: some MCP source fails preparation and `tools.resolved` records status=failed; the next boundary injects `tool_unavailable` (name and reason). Afterwards the configuration is fixed and preparation succeeds, and `tool_recovered` is injected. After the source is removed from the configuration, the snapshot takes only the sources configured in the current assembly and no longer reminds about it.
5. **Version change**: after an upgrade the snapshot fields change (the format version does not match); the baseline is injected once more, not misreported as "the environment changed".

## Then

- Every reminder is an `input.received` (kind=system_notice, source=environment) with source key `environment:{run id}:{step number}`, and takeover replay does not repeat it.
- No change, no injection: with identical snapshots across several consecutive boundaries, the journal has no new reminder row.
- Each kind of environment reminder body uses Markdown headings and fields: a model switch carries the original and the current model, the permission reminder keeps the permission description, an unavailable tool source carries the name and the existing reason, and the recovery reminder corresponds to the same source; when sent to the model they keep the standard `system-reminder` wrapping and the original `kind`, and the body is passed as-is.
- In all three cases (model switch, device switch, tool-source failure), the in-memory context equals the rebuild by `context_for()` (V-18).
