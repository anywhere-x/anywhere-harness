---
id: list-subagents-committed-directory
title: The subagent overview pages by identity and re-checks the caller's authorisation
proves: [BL-18, BL-23, BL-27]
edge: [工具与权限：列表翻页期间子代理状态改变, 工具与权限：查询已派遣尚未创建的子代理]
---

English | [中文](list-subagents-committed-directory.zh.md)

## Given

The main agent has dispatched several subagents. Some of the subagents have started working; there are also identities just dispatched but not yet created.

## When

1. The main agent reads the first screen through the model tool, and after some subagents' status has changed continues reading with the original cursor.
2. In another session, try to use that cursor; have a subagent try to call the main agent's overview tool.
3. After the call has started and before the directory is read, rotate the product key, then issue another read.

## Then

- Identities not yet created show as `dispatched`. Existing identities page by stable id, and a status change makes no id repeat or go missing. Each item carries only the committed status and the latest work preview.
- A cross-session cursor and a subagent call are explicitly rejected. After the revocation an error is returned, and the rejection is not interpreted as there being no subagents.

## Glossary

- **Subagent overview** is the current subagent identities, status and latest work that the main agent reads through `ListSubagents`.
