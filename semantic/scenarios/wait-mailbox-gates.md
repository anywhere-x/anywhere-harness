---
id: wait-mailbox-gates
title: The two gates of an inbox wait - with a message it completes at once, with no waitable source it skips directly
proves: [BL-13, A-07, A-06, M-11]
edge: [工具与权限：`WaitMailbox` 等待中收件箱进了消息, 工具与权限：`WaitMailbox` 等的是子代理结果，等待中来的却是用户消息, 工具与权限：没有在途投递、没有执行中的子代理、也没有后台进程行, 工具与权限：子代理调用 `WaitMailbox`，自己既没有在途投递也没有后台进程行, 地基：目标是自己的一条“停止子代理”投递在途]
---

# The two gates of an inbox wait - with a message it completes at once, with no waitable source it skips directly

English | [中文](wait-mailbox-gates.zh.md)

## Given

Reproduce with a real engine process plus a scripted model service. The main agent `m` calls the inbox wait.

## When

1. A message enters the inbox while waiting: the wait completes and this step resumes, and the next intake sees the body
   (BL-13, A-06).
2. There is no in-flight delivery, no running subagent and no background-process row: the Runtime first judges
   "is there anything that could still land in this agent's inbox"; if not it does not suspend and writes no wait start,
   and the tool returns `skipped` plus a sentence of explanation (A-07, BL-22).
3. The inbox wait is called right after a subagent is dispatched, before the subagent is registered: the delivery creating the subagent is still in flight,
   and it suspends as usual — this subagent is certain to be born, and is certain to deliver its result back (A-07, SA-02).
4. A subagent calls the inbox wait while it itself has neither an in-flight delivery nor a background-process row: always skipped
   (it has no subagents, which prevents the main agent and a subagent waiting for each other) (BL-22).
5. The only in-flight delivery is a stop of this agent: it writes no message body, and does not count as a waitable source.
6. The main agent dispatches a subagent and calls the inbox wait for its result. While it is suspended, no subagent message exists; instead the user sends an ordinary message.

## Then

- The wait truly begins only when "there is a waitable source"; the criterion is whether anything is in flight, not whether the subagent
  is alive at this moment (A-07).
- The meaning of completion is only "the inbox has content"; the body is seen only at intake (BL-13).
- On a skip the result carries a reason and a hint of what to do next, so the model need not guess (BL-22).
- On completion the result states that some inbox message ended the wait, that this may be a user message and not the awaited report, and that the body is read in at the next step. The user's message is then read in carrying `mid_run`; no subagent report is delivered, and the wait's result and the read-in together give the model no reason to expect one (BL-13, A-06, M-11).

## Glossary

- **Waitable source**: a possible source that adds content to this agent's inbox once it takes effect — a content message
  addressed to this agent, a "create subagent" delivery this agent sent out that has not yet taken effect, a running subagent, a row in the background-process
  table; user messages and a "stop itself" delivery do not count.
