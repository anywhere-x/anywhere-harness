---
id: mailbox-optional-label-no-source
title: An inbox wait does not depend on the display description; with no message source it skips directly
proves: [A-07, BL-12, BL-22, TL-15]
edge: [地基：没有在途投递、没有执行中的子代理、也没有后台进程行, 工具与权限：没有在途投递、没有执行中的子代理、也没有后台进程行, 工具与权限：WaitMailbox 调用不带 wait_for]
---

English | [中文](mailbox-optional-label-no-source.zh.md)

## Given

One agent has no in-flight delivery, running subagent or background process; another agent still has a subagent it can wait for.

## When

1. Both agents leave wait_for unfilled and call the inbox wait carrying only a legal deadline duration.

## Then

- The agent without a source directly gets skipped and an explicit reason; no inbox-wait start is written and it does not suspend.
- The agent with a source starts waiting normally; the dispatch arguments keep the shape with the display description unfilled, and the description is not an execution condition.

## Glossary

- **Display description**: the short text for humans in wait_for; it takes no part in the wake judgement.
