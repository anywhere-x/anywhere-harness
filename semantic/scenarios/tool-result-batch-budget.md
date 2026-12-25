---
id: tool-result-batch-budget
title: Concurrency and recovery share the same set of tool result preview budgets
proves: [TL-19, TL-20]
edge: [工具与权限：同一回答有多条大工具结果并发或跨节点恢复]
---

English | [中文](tool-result-batch-budget.zh.md)

## Given

A group of model answers declares 11 tool calls, each result on its own reaching 10% of the window; the whole group is also configured with a text preview budget of 10% of the window.

## When

1. Execute the tools concurrently in the order opposite to the declaration.
2. After executing some of the calls, reconstruct the advancing environment and continue the unfinished calls.
3. Use a fixed budget, a percentage budget, and a budget smaller than the number of calls respectively.

## Then

- The total preview is allocated by the shared budget, and each result is also bound by its own limit; the integer remainder is allocated by the original declaration order, and a zero share still keeps the full-text reference.
- Completion order and recovery do not change each call's share; every full text is saved on the device and can be read back.
- The occupancy of engine reminders and protocol structure is still counted by real content, and the text preview budget cannot be treated as the token total of the whole request.

## Glossary

- **Effective configuration** means the product configuration this run actually adopts.
