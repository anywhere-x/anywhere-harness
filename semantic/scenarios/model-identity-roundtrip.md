---
id: model-identity-roundtrip
title: The product model identity survives save, reload and exact echo
proves: [CF-23, SV-09, CF-11]
edge: [地基：模型身份保存重载或子代理与分叉回显]
---

English | [中文](model-identity-roundtrip.zh.md)

## Given

The product catalogue has two model records with the same name and protocol, each with its own product model identity.

## When

1. The product selects one of them and sends the complete configuration; after saving, it reopens the session.
2. Dispatch a subagent that inherits the model and one that explicitly selects the other model, then fork the main session and read the state.
3. Modify only the product model identity, comparing the model request and the environment reminder; also read a model whose identity is missing and one deleted from the catalogue.

## Then

- The complete configuration and the state snapshot keep the product model identity as-is; the inherited and the explicit model each keep their own identity, and neither fork nor reload loses it.
- The input box restores that identity exactly; a missing or empty identity stays unselected, and a model deleted from the catalogue keeps the original identity with a prompt to reselect, inferring from neither the model name nor the protocol.
- Changing only the identity changes neither the actual model request, the environment reminder nor the AI approval input.

## Glossary

- Product model identity: the model.id the product provides and the engine keeps and echoes as-is.
