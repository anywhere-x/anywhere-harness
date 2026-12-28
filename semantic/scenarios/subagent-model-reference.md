---
id: subagent-model-reference
title: The model reminder gives one copyable spelling per model, and resolution tells four refusals apart
proves: [SA-17, CF-19, BL-01, BL-05]
edge: [工具与权限：派遣或续发的模型参数不符合选模规则]
---

English | [中文](subagent-model-reference.zh.md)

<a id="given"></a>

## Given

The main agent's model catalogue holds one model with a unique display name, one model with no display name and only a declared model name, and two models that share a display name but differ in input capabilities. The automatic-selection subagent definitions all select from this catalogue.

<a id="when"></a>

## When

1. The main agent reads the initialisation model reminder and copies one of the combinations to dispatch a subagent.
2. The main agent dispatches with the display name, the model id and the provider plus model name spellings, then once more omitting the level.
3. The main agent dispatches with a name that does not exist, with the shared display name, and with a level that does not exist, then omits `model` on an automatic definition and passes `model` on a fixed definition.
4. The main agent sends a follow-up to an existing subagent, repeating one of the refusals above.

<a id="then"></a>

## Then

- The current-model line and the selectable model catalogue use one spelling. An entry whose display name is unique lists only the display name and its level combinations, without the model id; entries that share a display name each list the model id, their own input capabilities and level combinations that start with the model id; an entry without a display name uses the declared model name. No protocol prefix appears in the catalogue.
- All three spellings resolve to the same catalogue entry and dispatch successfully; omitting the level selects the entry's declared default level.
- The four refusals each state their reason: an unknown name lists the usable names; a shared display name lists every candidate's model id; an unknown level lists that entry's levels; a missing required model lists the usable combinations. Passing `model` on a fixed definition says that definition uses a fixed model and the argument must be omitted.
- Each refusal is `invalid_params` and writes no cross-agent delivery; a follow-up refusal matches the dispatch one.

<a id="glossary"></a>

## Glossary

| Term | Meaning |
|---|---|
| Display name | A catalogue entry's `label`, or its declared model name when it has none |
| Model id | A catalogue entry's `id` |
| Level | A model's thinking level |
