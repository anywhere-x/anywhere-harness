---
id: subagent-followup-title
title: A follow-up task must declare a non-blank title explicitly, and it is delivered as is
proves: [BL-05, BL-07, SA-05]
edge: [工具与权限：续发任务标题缺失、为空白或类型不符]
---

# A follow-up task must declare a non-blank title explicitly, and it is delivered as is

English | [中文](subagent-followup-title.zh.md)

## Given

The main agent has dispatched a subagent of this session. The main agent keeps sending it tasks, and the permissions allow sending directly or require approval first, respectively.

## When

1. When the main agent sends a follow-up task, it respectively omits the task title, and passes an empty string, pure whitespace or a non-string title.
2. The main agent explicitly provides a non-blank title different from the body and carrying leading and trailing spaces, sends the follow-up task and completes the delivery.

## Then

- Invalid titles are all rejected with `invalid_params`; they do not enter approval, are not dispatched, and produce no follow-up delivery or subagent inbox message.
- A normal follow-up returns `sent` and writes only one follow-up delivery; the title delivered to the subagent inbox is verbatim what was declared, the body is unchanged, and the message kind is a user message carrying the wake flag.
- The tool argument schema declares `task_title` as a required string, and the title argument the model sees is still placed before the body.

## Glossary

- **Follow-up**: the main agent appending a task to an existing subagent.
- **Task title**: a passage of non-blank text the caller provides explicitly, used to display this turn's task.
