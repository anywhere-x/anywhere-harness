---
id: inbox-handover-to-timeline
title: Messages hand over from the inbox into the timeline: unread, card swap on intake, and machine deliveries
proves: [SV-07, SV-08, IB-02, IB-04, V-20, V-23, CF-30]
edge: [服务接口：代理正在执行时产品又发了一条消息, 服务接口：收件箱写入所在的事务回滚, 服务接口：同一个请求编号重发、内容一致, 服务接口：子代理结果投进主代理收件箱, 服务接口：执行由子代理结果等机器投递唤醒]
---


# Messages hand over from the inbox into the timeline: unread, card swap on intake, and machine deliveries

English | [中文](inbox-handover-to-timeline.zh.md)

## Given

The main agent `m` of session `s-ib` is idle. The product sends messages on the conversation interface, each request carrying a request id; the interface calls only two endpoints — it reads the history endpoint once when opening, and afterwards only receives the event stream; it holds no message content of its own, infers no "running" locally, and does not read the history endpoint back.

## When

1. The product sends a user message "check first" with request id `r-2`: after the inbox write commits it receives one `docs`, carrying only `inbox`, with this message in `items` (`request_id: r-2`, kind `user_message`). The interface shows it as "unread".
2. The run starts and intakes `r-2` in the same commit: one `docs` is received, carrying at once the `inbox` without `r-2`, the `agent` with `status: running`, the new run card on the timeline (`trigger: {kind: user_message, request_id: r-2}`) and the input card with `request_id: r-2`. In one update the interface swaps the "unread" entry in place for the input card, a run card appears below it, and the working time is counted from `started_at`.
3. Mid-run the product sends `r-3` "one more thing": it receives the `inbox` with `r-3`, and the interface shows it at the bottom of the run card. Sending again with the same request id and the same content: it returns "delivered" and pushes no more `docs`. After the next step boundary intakes it, one `docs` carries at once the `inbox` without `r-3` and the `r-3` input card inside the run card, and the position does not jump.
4. A subagent sends the main agent a midway report (`subagent_message`) and, after closing, hands back a subagent result (`subagent_result`) that wakes the main agent's next run: in the parent's public unread inbox snapshot (`docs.inbox` / `queued_inputs`), both keep the envelope metadata (`kind`, `request_id`, `origin` and so on): `subagent_message` publishes the delivered title and body as-is, and `subagent_result` likewise publishes the delivered body as-is, with `title` being this round's task title. After intake, the run card's `trigger` is `{kind: subagent_result, request_id: delivery id}`; what appears on the timeline is the inbox message card (`kind: inbox.message`, payload `{kind, source: inbox, title, content, request_id: delivery id, origin?}`), not a user message card: the `title`/`content` of `subagent_message` are the delivered title and body as-is, consistent with when it was unread; the `content` of `subagent_result` is likewise the delivered body as-is, and `title` is this round's task title. The parent model's internal context receives the original title and body as usual, while the user views the output, already redacted per CF-30, on the subagent timeline through the subagent directory's `result_preview` and the subagent detail.
5. The transaction the inbox write is in rolls back: no `docs` is pushed, and the revision number does not change.

## Then

- In the commit that intakes a message, the inbox change and the input card are in the same `docs` (SV-07, IB-04).
- A user message card from a product request carries `request_id` and no `config`; a machine delivery produces an inbox message card, with payload `{kind, source, title, content, request_id}`, `request_id` being the delivery id, and no `messages` list (SV-08, V-23, IB-02, IB-04).
- The parent's public surface (`queued_inputs`, `docs.inbox` and the parent timeline's `inbox.message` cards) keeps the envelope metadata: `subagent_message` and `subagent_result` both publish the delivered title and body as-is (they are messages a subagent hands to the main agent, and no side's `model_output_redaction` is applied), and the `title` of `subagent_result` is this round's task title (`background_process` still keeps the title and body redacted per CF-29); what the parent model's internal context receives is exactly that same original text, and the user views the redacted output on the subagent timeline through the subagent directory's `result_preview` and the subagent detail (V-23, SV-07, SV-08, CF-30).
- The product identifies the unread entry in the inbox and the user message card on the timeline as the same message by `request_id`, not by comparing bodies (SV-08).
- A transaction writing to or intaking from the inbox raises the revision number of the inbox snapshot; a rolled-back transaction pushes no `docs` and the revision number does not change (V-20).

## Glossary

- **Document-change event**: the `docs` on the event stream, the entries and snapshots one commit changed, with the content pushed along with the event (SV-03).
- **Revision number**: one per agent, incremented in the transaction that changes its outward document; each snapshot and each entry records the value from the change that produced it (V-20).
- **Request id**: the `request_id` the product gives when sending a message; the product uses it to identify the unread entry and the user card on the timeline as the same message (SV-08).
