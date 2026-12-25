---
id: context-usage-baseline
title: The signed context detail adopts the current agent's effective usage baseline
proves: [SV-09, CP-02, V-19]
edge: []
---

English | [中文](context-usage-baseline.zh.md)

## Given

The same product owns agents with an effective model configuration; the provider reports back either complete usage or usage with one side missing.

## When

1. Report partial usage, a real zero usage and complete non-zero usage; read the context after the configuration takes effect and check it against the agent state of the same revision.
2. After a usage baseline has been established, commit a model call that gives only one side of the usage, and read the model context.

## Then

- Partial usage cannot establish a baseline, and the detail declares `basis=estimate`. Complete usage can establish a baseline, and a real zero also uses `basis=usage`.
- Added messages are counted on per V-19 only. Partial usage does not recalibrate an existing baseline. The standard total of an effective baseline agrees with `used` of the agent state of the same revision, and the five items plus the unclassified value add up strictly to that value.

## Glossary

- **Usage baseline**: the standard total calibrated by the complete input and output usage of one successful call, changing as messages are added.
