---
id: hook-config-and-injection-boundaries
title: Hook ids are unique across timings, and an injection length over the limit is rejected per declaration
proves: [HK-01, HK-02, HK-10]
edge: [工具与权限：两个时机的处理者用了同一个 `id`, 工具与权限：注入正文超过 8000 字符]
---

English | [中文](hook-config-and-injection-boundaries.zh.md)

## Given

The product declares hooks for the step boundary and the ending gate.

## When

1. Two different timings use the same handler id; load the configuration.
2. With a legal configuration, have the step boundary hook inject 8000 and 8001 characters respectively; declare pass and fail for the over-limit cases.

## Then

- The duplicate id is rejected when the configuration loads, before any hook has run.
- 8000 characters are injected in full; 8001 characters are handled as an invalid response, and cannot be truncated and passed off as a success.
- pass ignores the over-limit injection and continues; fail fails the run; neither over-limit outcome sends the body into the context.

## Glossary

- **Boundary scenario** means a situation outside ordinary operation that needs a definite result and can be verified repeatably.
