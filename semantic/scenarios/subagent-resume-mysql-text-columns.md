---
id: subagent-resume-mysql-text-columns
title: On MySQL, a follow-up to a subagent can read text columns such as the definition name
proves: [SA-05]
edge: [地基：存储：MySQL 文本列的二进制排序规则]
---

English | [中文](subagent-resume-mysql-text-columns.zh.md)

## Given

The session already has an existing subagent whose parent agent holds a valid lease. The deployment uses MySQL storage; text columns such as `view_agent.definition_name` use a binary collation (the table default `utf8mb4_0900_bin`).

## When

1. The parent agent, in a run, calls the follow-up tool, targeting the existing subagent.
2. The engine reads that subagent's definition name, effective configuration and permission source, and prepares the follow-up delivery.

## Then

- The read succeeds, and the follow-up proceeds through adjudication and delivery by the normal flow, without a storage-backend error because of the text columns' protocol types.
- The definition name is returned as text, consistent with the results on SQLite and PostgreSQL.
- The same call behaves the same across the three stores, with no MySQL-only failure.
