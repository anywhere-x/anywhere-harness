---
id: subagent-context-overrides
title: A subagent's window is overridden independently, and undeclared fields inherit the parent configuration
proves: [CF-10, CF-11]
edge: [地基：子代理模型窗口不同且声明 context.window, 地基：子代理 context 含未知字段或非法限额]
---

English | [中文](subagent-context-overrides.zh.md)

## Given

The main agent's window is 128000, and two subagents each use their own model.

## When

1. The first subagent is given only a declared window of 16000, and the second only a declared tool-result limit.
2. The subagents are created by actual dispatch, and the persisted and effective configurations are read; after the main configuration is saved and restored, they are derived again.
3. An illegal window, an illegal limit and an unknown context field are submitted separately.

## Then

- Each subagent uses its own explicitly declared value, and the remaining fields inherit the parent configuration field by field; the parent configuration is not modified.
- Persisting and restoring keep the subagents' override fragments; the dispatch path loses no fields and does not guess the window from the model name.
- Illegal fields are rejected at load, the error locating to the specific subagent's context.

## Glossary

- **Effective configuration**: the product configuration actually adopted by this run.
