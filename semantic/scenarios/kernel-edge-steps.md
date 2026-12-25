---
id: kernel-edge-steps
title: Kernel step boundaries - unread messages do not veto an end, explicit veto and error outcome, concurrent tools enter the model in declared order
proves: [K-13, K-16, M-04, W-02, W-03, D-07]
edge: [地基：执行快结束时收件箱有新请求, 地基：结束时收件箱只有不唤醒的消息, 地基：结束关的 `stop_before` 出错, 地基：并发工具按完成顺序结束]
---

# Kernel step boundaries - unread messages do not veto an end, explicit veto and error outcome, concurrent tools enter the model in declared order

English | [中文](kernel-edge-steps.zh.md)

## Given

The main agent's run dispatches three tool calls concurrently, in declared order A, B, C. The product can configure an ending hook; each branch below is observed independently.

## When

1. The ordinary intake completes before this step begins, and while the model is answering the inbox receives a new wakeable request. The model gives a final answer with no tool call, and the product does not explicitly veto the end: the current run winds down directly, adding no model call for this unread request.
2. The upper-layer advancer checks the wake condition after the wind-down, or patrol checks in its place, and starts the next run by the existing rules; the new request is intaken at the start of the new run.
3. In another run, at the end the inbox holds only a non-waking system notice: the current run ends as usual, the notice stays in the inbox, and the upper layer does not start a run on its own because of this notice.
4. In another case, after the final answer the product's ending hook explicitly answers veto: the current run continues to the next step, intaking at an ordinary step boundary the reason to continue and the readable unread messages, and then calls the model.
5. The ending check itself errors: it is handled as stop and leaves an error signal; after the model gives the final answer this run ends, and it does not waste one model ask per step all the way to the hard limit. The failure policy the product hook declares still separately decides to let the end through or wind down as failed.
6. The concurrent tools end in completion order (C fastest): the views store each `tool.ended` in completion order; before being sent to the model, the model socket's common layer uniformly reorders them into A, B, C.

## Then

- The final answer ends the current run; during the wind-down the inbox is neither checked nor intaken, and no extra step of the current run is opened because of unread messages. The new request's `input.received` belongs to the next run and is committed together with the next `run.started`.
- Unread messages are not lost; whether to start the next run is decided by the upper-layer advancer or patrol per W-02, W-03 and D-07. A non-waking message stays in the inbox and cannot start a run on its own merely by being unread.
- Only an explicit product veto continues the current run at a vetoable end, and the next step brings messages in by the ordinary intake rule; an error in the ending check itself stops, leaving a signal, and does not spin to the hard limit.
- The journal keeps the tools' completion order (facts are not rewritten), and reordering happens only at this one point, the common layer before entering the model.

## Glossary

- **Ending gate**: the check port that, before every run winds down, judges whether the product explicitly asks to continue; it does not read the inbox.
- **Synchronous hook**: a product hook the run must wait for its return before going on.
- **Declared order**: the order in which the model lists the tool calls within the same message; entering the model follows it.
