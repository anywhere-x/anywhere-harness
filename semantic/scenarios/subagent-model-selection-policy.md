---
id: subagent-model-selection-policy
title: Dispatch and follow-up by a subagent's model-selection rule
proves: [SA-17, BL-01, BL-05]
edge: [地基：新派遣的子代理使用自动选择、固定模型或继承主代理并固定, 工具与权限：派遣或续发的模型参数不符合选模规则]
---

English | [中文](subagent-model-selection-policy.zh.md)

## Given

The main agent's effective configuration contains three kinds of subagent definition — automatic selection, a fixed model, and inheriting the main agent and fixed — and provides several selectable models and reasoning levels.

## When

1. The first time the main agent dispatches the automatic-selection tier, it omits the model and provides a valid selection respectively. For the fixed-model tier and the tier that inherits the main agent and fixes it, it tries passing a model and omitting the model respectively.
2. The main agent changes its own model and the subagent definitions. It sends a follow-up to an existing subagent: for the automatic-selection tier it omits and explicitly selects another model respectively; for the fixed-model tier and for the tier that inherits the main agent and fixes it, it tries passing an override and then omits the model and retries. It dispatches a new instance by the definition of the tier that inherits the main agent and fixes it.

## Then

- On a first dispatch only the automatic-selection tier MUST be passed a valid model and reasoning-level combination. The fixed-model tier uses the selection in the configuration, and the tier that inherits the main agent and fixes it uses the main agent's effective selection and window at the time the first dispatch is accepted.
- When an automatic-selection follow-up omits the model, the target's currently effective selection is reused, and when it selects explicitly the new selection is used. Existing subagents of the fixed-model tier and of the tier that inherits the main agent and fixes it reject a re-selection and keep using the locked selection. A new instance of the tier that inherits the main agent and fixes it uses the main agent's changed model.
- When an argument violates the model-selection rule, the call returns `invalid_params` before dispatch and produces no corresponding cross-agent delivery.
