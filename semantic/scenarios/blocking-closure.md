---
id: blocking-closure
title: The openings of approval and wait - begin, end once, time out, stop wind-down and the waitable-source decision
proves: [A-02, A-03, A-05, A-06, A-07, D-04, D-05, D-06]
edge: [地基：调用 `WaitMailbox` 时收件箱里已有没读入的消息, 地基：等待中子代理结果或用户消息送到, 地基：收件箱等待到了截止时间仍为空]
---

# The openings of approval and wait - begin, end once, time out, stop wind-down and the waitable-source decision

English | [中文](blocking-closure.zh.md)

## Given

Session `s-bl`, main agent `m`, no subagent running, and the background-process table is empty too. It starts a step in which the model wants to call a high-risk tool.

## When

1. The tool is adjudicated on the spot before dispatch, and the decision is "requires approval": the tool is not dispatched, and the blocking module opens an approval: it writes `approval.started` with the complete action awaiting approval, the block id and the deadline (an absolute timestamp), and it is visible at once in the pending-block view.
2. The user approves; the integration layer calls `resolve` with the block id: it writes `approval.ended(approved)`, committed on its own.
3. A `resolve` for the same thing arrives again (a duplicate answer): the first to commit takes effect, the later one receives "already ended", and no second ending row appears.
4. In another call, a wait with a deadline reaches it still without a result: patrol ends it with `timed_out`, and the tool returns as failed.
5. The user stops this agent: the stop wind-down ends the blocks not yet ended with `cancelled`, and the tool call is wound down as usual.
6. The model changes its mind and calls the inbox wait instead. Before it begins, it is first decided whether this agent still has a waitable source: only a running subagent or a row in the background-process table counts; a user message does not.
7. The decision passes, the wait begins, the agent suspends and releases the execution right. Then a subagent result arrives: the inbox has content, the wait completes, and this step resumes.
8. On resumption it looks only at "whether all of this step's blocks are resolved", not at the delivery content: with all resolved, the approved call is resumed (dispatched for the first time from the approval snapshot), and the wait's result is written as `tool.ended`.

## Then

- Every block writes `started` when it begins and `ended` when it ends, the deadline being an absolute time; a wait without a deadline (such as the product's own question tool) has an empty deadline in the pending-block view.
- A block has only one ending row: the first to commit takes effect, and a duplicate answer receives "already ended".
- A timeout gives the outcome by kind: approval → `approval.ended(timed_out)` and the tool is not executed again; wait → `wait.ended(timed_out)` and the tool returns as failed.
- Stopping ends pending blocks with `cancelled`, leaving no dangling block.
- The completion of an inbox wait says only "the inbox has content", and the body is not in the wait result; after resumption the message is intaken as usual at the next step boundary. It does not say which message ended the wait, nor whether the awaited source has replied.
- When there is no waitable source the wait does not begin: no `wait.started` is written, nothing is suspended, and the tool call ends on the spot with "no waitable message source".
- Resumption looks only at the pending-block view and does not read the delivery content.
