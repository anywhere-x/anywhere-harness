---
id: context-distribution
title: The context window shows five mutually non-overlapping usage estimates
proves: [SV-01, SV-09, PV-04, SW-02]
edge: []
---

English | [中文](context-distribution.zh.md)

## Given

The current input contains a system prompt, a skill list, built-in tools, MCP tools and a conversation with images.
The user views the usage in the input-box ring popover or the ContextPanel overview, on the main agent or a subagent.

## When

1. Read the current input distribution under the three protocols, and change the skills, tools and image content.
2. Use confusable tool names, declaring built-in and MCP sources separately; then override the final request's tools or system input.
3. Open both displays, switch session and agent, and make an old request arrive late or make a read fail.

## Then

- The distribution contains exactly five items: system prompt, built-in tools, MCP tools, skill list and context; skills are not counted again in the system prompt, and images are counted only in context.
- Each item plus unclassified usage adds up to the distribution's total estimate, and the proportions use the distribution's total estimate; the standard total adopts the last complete usage plus the estimate for later-added messages; the five items' raw weights are scaled by this total, and the integer sum, the title and the distribution MUST agree. A new complete usage recalibrates; without a baseline, a complete estimate with an explicitly declared source is used.
- Tool classification recognises only an explicit source and cannot infer from the name; after the final request overrides, superseded content is no longer counted.
- The two displays reuse the same display semantics, showing approximate values and segmented proportions but not the calculation method; unknown sources and unmeasured images do not pass themselves off as a complete estimate.
- Reading happens only when a display is needed; after an identity switch the old distribution disappears at once, and an old request does not pollute the new identity; a failure does not affect the known standard total and does not call the model.

## Glossary

- **Usage distribution**: the five estimates of the current input, mutually non-overlapping, scaled together to the standard total of the complete usage baseline plus later increments.
- **Unclassified usage**: content whose estimate is known but whose producer declared no source; it cannot be guessed into some tool category.
