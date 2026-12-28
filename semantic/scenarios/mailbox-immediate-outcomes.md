---
id: mailbox-immediate-outcomes
title: An inbox wait completes or skips immediately
proves: [A-06, A-07, BL-12, BL-13, BL-22]
edge: [地基：调用 `WaitMailbox` 时收件箱里已有没读入的消息, 地基：没有在途投递、没有执行中的子代理、也没有后台进程行, 工具与权限：没有在途投递、没有执行中的子代理、也没有后台进程行]
---

English | [中文](mailbox-immediate-outcomes.zh.md)

## Given

The main agent can call the inbox wait. Set up respectively a session with no message source and a session where a user message has already arrived in the inbox.

## When

1. The session without a source calls the inbox wait passing only the deadline duration.
2. The other session receives a user message before the model returns a tool call, then calls the inbox wait.

## Then

- With no source it returns skipped directly, with a reason and a hint.
- With a message already present it returns the completion hint immediately. The message body does not enter the tool result; it is handed to the model only at the next intake. The completion hint says that some inbox message ended the wait and that this says nothing about the awaited source; the skip result states why it did not wait and what to do next.
- Neither call produces an inbox-wait start record, and the tool winds down on the spot.

## Glossary

- **Winding down on the spot** means the tool gets its result directly and the execution stays continuous.
