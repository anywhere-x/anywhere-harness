---
id: orchestration-rejects
title: Six pre-dispatch rejections of the orchestration tools - name, id, identity, arguments, duration, out-of-role tools
proves: [BL-03, BL-01, BL-09, BL-21, BL-15, BL-16, SA-15]
edge: [工具与权限：派遣的模板名不在列表里, 工具与权限：子代理的清单里混入派遣工具, 工具与权限：查一个不存在的子代理编号, 工具与权限：两个不同调用推出同一个子代理编号, 工具与权限：`WaitMailbox` 不带截止时长、或不在 5 秒到 15 分钟之间, 工具与权限：子代理发消息时标题留空, 工具与权限：主代理调用 `SendParentMessage`]
---

# Six pre-dispatch rejections of the orchestration tools - name, id, identity, arguments, duration, out-of-role tools

English | [中文](orchestration-rejects.zh.md)

## Given

Reproduce with a real engine process plus a scripted model service. The main agent `m` has dispatched the subagent
`sub-4`; the subagent has no dispatch tool in hand.

## When

1. The dispatched template name is not in the list: rejected before dispatch, `template_not_found` (BL-01,
   BL-03).
2. A dispatch tool is mixed into the subagent's manifest (the model tries to dispatch one level deeper): rejected before dispatch,
   `invalid_params` (BL-09).
3. Querying a subagent id that does not exist: rejected before dispatch, `agent_not_found`
   (BL-21).
4. Two different calls yield the same subagent id: rejected before dispatch, `id_conflict`,
   exposed as a fault (SA-15, BL-03) — an id identity does not admit two sources.
5. `WaitMailbox` without a deadline duration, or one not between 5 seconds and 15 minutes: rejected by
   argument validation (BL-12, BL-14).
6. A subagent sends a message with the title left blank: rejected before dispatch (BL-15, BL-17); the main agent calls
   `SendParentMessage` (it has no superior): likewise rejected (BL-16, BL-17).

## Then

- All six rejections happen "before dispatch": no tool row, no delivery, no state change
  (BL-03).
- Each rejection carries a distinguishable error name, and what the caller gets is a conclusion, not an exception (BL-01,
  BL-09, BL-21, SA-15).

## Glossary

- **Pre-dispatch rejection**: what happens when argument and identity validation fail; it produces no fact row.
