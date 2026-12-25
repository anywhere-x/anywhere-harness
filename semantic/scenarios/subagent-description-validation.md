---
id: subagent-description-validation
title: A subagent's purpose description must be a non-empty string
proves: [CF-11]
edge: [地基：子代理定义缺 `description`（或非非空字符串）]
---

# A subagent's purpose description must be a non-empty string

English | [中文](subagent-description-validation.zh.md)

## Given

The product configures subagent definitions, and the model needs to decide dispatch targets by the purpose description.

## When

Subagent definitions with no purpose description, an empty string, all whitespace, a null, a number and an array are loaded separately, and compared against a valid description.

## Then

- Illegal definitions are rejected at load, the error position being exact to `subagents[0].description`, and the name does not substitute for the purpose (CF-11).
- A valid purpose description is kept as-is, and the display name default is still produced by the established rules (CF-11).

## Glossary

- **Purpose description**: the `description` field in a subagent definition by which the model selects a dispatch target.
