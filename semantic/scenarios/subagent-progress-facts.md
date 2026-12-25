---
id: subagent-progress-facts
title: A subagent's latest work and to-dos come from facts and go through redaction and budget trimming
proves: [BL-18, BL-20, SA-06]
---

English | [中文](subagent-progress-facts.zh.md)

## Given

The subagent already has several model turns, tool calls and Todo records; the descriptions among them may contain credential-shaped text and very long text.

## When

1. The subagent completes several rounds of checking and tool calls, and updates the Todo.
2. The main agent calls the tools for viewing progress and listing.
3. When the number of subagents exceeds the single list budget, keep reading from the returned position.

## Then

- The latest work is grouped by run and step, keeping the actual descriptions and tool names / declared outcomes of the latest three rounds, and is not padded with lifecycle-bookkeeping kinds.
- The Todo comes from the latest committed state, and the complete state count does not change because entries are trimmed.
- No command, path, arbitrary argument, thinking or tool-result body is returned; titles, descriptions and the Todo are redacted first and then truncated, and the omission is declared explicitly.
- The query window and the single list are bounded; paging can reach every subagent identity; the query changes neither the target's journal nor its state.

## Glossary

- **Latest work round**: the committed descriptions and tool activity within the same run and the same step.
