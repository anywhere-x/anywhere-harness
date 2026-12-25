---
id: hook-stop-pending-timeout
title: Unread messages do not skip the ending hook, and a real hook timeout winds down as a failure
proves: [HK-06, HK-14, K-13]
edge: [工具与权限：收件箱里还有未读消息, 工具与权限：`stop` 钩子超时，声明的 `on_failure` 是 `fail`]
---

English | [中文](hook-stop-pending-timeout.zh.md)

## Given

The agent already has a user question, and the model is ready to give its final answer. The ending hook declares that a failure fails the run.

## When

1. There are still unread messages when the model gives its final answer; the engine asks the ending hook as usual, the hook releases, the current run ends, and the unread messages stay in the inbox.
2. In an independent run there are likewise unread messages; the ending hook actually receives the request but does not answer within the declared term.

## Then

- Unread messages neither make the current run continue nor skip the ending hook; the release branch calls the hook only once and the model only once, and the wind-down intakes no new message.
- A real network timeout hands a failure result back through the ending gate, the journal has one failed final outcome giving the timeout reason, and there is no late veto instruction in the inbox. The existing unread messages are kept, and the upper layer decides the follow-up execution by the existing wake rules.

## Glossary

- **Ending hook**: the synchronous interface by which the product gives a reason to continue at an ending that can be vetoed.
