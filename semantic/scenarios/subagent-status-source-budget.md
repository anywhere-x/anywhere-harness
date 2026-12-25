---
id: subagent-status-source-budget
title: When the subagent detail budget is insufficient, the original position and the known failure are kept
proves: [BL-26, TL-19, TL-20]
edge: [工具与权限：非 Read 工具显式声明源头已限制正文]
---

English | [中文](subagent-status-source-budget.zh.md)

## Given

The main agent has read the first segment of a subagent's long report, keeping the real cursor of the next segment.

## When

1. The same model reply issues several detail queries. The whole group has only a one-token body quota; two of them continue the original cursor, and another queries a record that does not exist.
2. The main agent issues another group of queries with the saved original arguments; both the single-result and the whole-group limits are percentages, and the configuration omits the window.

## Then

- With an extremely small share and a zero share, the original-cursor queries return an empty body, declare `source_bounded`, and the reminder carries the original arguments and the semantics of the unadvanced position.
- When querying a record that does not exist, the persistent outcome is `failed`. When the body quota is zero, the model can still see `item_not_found` in the appended reminder.
- The percentage is computed on the effective window of `128000` tokens, and the whole-group quota is allocated with the integer remainder by declaration order. Every response obeys its share this time.
- The queries all continue from the saved character position, and the text is identical to the safe record starting at that position.

## Glossary

- **Body quota** means the number of result body characters this tool call may return.
