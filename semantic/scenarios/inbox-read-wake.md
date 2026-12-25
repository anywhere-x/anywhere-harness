---
id: inbox-read-wake
title: Inbox intake and wake - intake at run start, a catch-up read at step boundaries, woken from idle by a message
proves: [IB-02, IB-03, IB-04, IB-05, IB-06, IB-11, W-02, W-03, D-02, D-07]
edge: [地基：执行开始前，唤起它的消息被撤回, 地基：用户停止或执行失败后，子代理结果、后台进程结局或系统通知送到, 地基：异常结束后，机器投递先到、用户消息后到, 地基：用户恢复后执行正常完成，机器投递再送到]
---

# Inbox intake and wake - intake at run start, a catch-up read at step boundaries, woken from idle by a message

English | [中文](inbox-read-wake.zh.md)

## Given

Session `s-70`, main agent `m` idle. The inbox table is empty.

## When

1. The product writes a user message (title "check the logs", wakeable) with request id `R-1`.
2. The writer decides by W-02: the agent is idle, the inbox has a wakeable item → contend for the lease and start a run. The intake at run start is in the same commit as `run.started` (IB-04), and the run title takes this message's title (IB-11).
3. Mid-run a subagent result arrives: it enters the inbox as usual; at the next step boundary `before_model` intakes it, writing `input.received`, and the model sees it in the next step.
4. After the run ends with `run.ended(completed)` the advancer decides once more by W-03: the inbox has a wakeable message again → the next run starts immediately. `completed` includes a budget cap; when there is no run outcome yet, a machine delivery carrying the wake flag can likewise wake as usual.
5. Only after the last run ends abnormally (`failed` or `interrupted`, including user stop, a model-call error and other run failures) do a subagent result, a background-process outcome or a system notice arrive: they enter the inbox as usual but do not wake (D-07).
6. The user then sends a message titled "continue", waking a new run; the run title and `trigger` point to this user message, and the machine deliveries that arrived earlier are intaken together at run start in arrival order.
7. The run after the user resumed ends normally with `completed`; when a machine delivery arrives again carrying the wake flag, it wakes a new run as usual.

## Then

- Intake = deleting the inbox rows and writing `input.received` in the same transaction; only a successfully intaken message enters the context (IB-05).
- A write with a duplicate source key returns "already delivered" and produces no second row (IB-03).
- The message that woke the run is withdrawn (withdrawal commits first): the run does not start and `run.started` is not written (IB-06).
- A machine delivery after `failed` or `interrupted` does not wake; a new run starts only when the next user message comes in, the accumulated machine messages are intaken together, and the run title and `trigger` both take that user message.
- With `completed` (including a budget cap) or no run outcome yet, a machine delivery carrying the wake flag can wake as usual; a run that completes normally after the user resumed obeys this rule too.
