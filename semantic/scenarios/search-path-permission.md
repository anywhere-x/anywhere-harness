---
id: search-path-permission
title: A search tool's path rule matches only the search starting point
proves: [TL-15, PM-02]
edge: [工具与权限：权限规则给 Glob / Grep 写 `path_matches`]
---

English | [中文](search-path-permission.zh.md)

## Given

The agent's current working directory is explicit; the product declares an ask-by-name approval rule for the search starting point of Glob and Grep.

## When

1. Designate a path that hits the rule and one that does not, using the same search expression.
2. Omit path and search from the current working directory; also make the pattern contain text that would hit the path rule.

## Then

- The rule looks only at the search starting point the path declares, and asks for approval when it hits.
- When path is omitted the search starts from the current working directory; the rule does not treat the pattern as a path.

## Glossary

- **Boundary scenario** means a situation outside ordinary operation that needs a definite result and can be verified repeatably.
