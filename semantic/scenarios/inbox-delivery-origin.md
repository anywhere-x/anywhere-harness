---
id: inbox-delivery-origin
title: Subagent and background-process notices keep their source identity
proves: [D-02, IB-02, IB-03, IB-04, M-07, SA-04, SA-13, BP-03, V-03, SV-07, SV-08]
edge: [地基：子代理与后台进程通知的来源相同正文不同身份]
---

English | [中文](inbox-delivery-origin.zh.md)

## Given

The main agent has dispatched two subagents with the same task title, and the agent has also started background processes on different devices. The message body cannot be used to judge the source.

## When

1. The subagents send a midway message and hand back a result respectively, and the background processes have their outcome judged.
2. Read the unread inbox, then intake the messages and look at the timeline and the input of the three model protocols.
3. Deliver the same message repeatedly, modify the source identity and deliver again; archive-restore the unread messages, and rebuild the views of the read messages.
4. Try to deliver a source envelope that is not an object or does not match the message kind.

## Then

- Subagent messages and results explicitly carry the precise agent_id of the sending subagent; the journal and the parent's model-context reminder keep the original task title or the original message title and the original text; the parent's public surface (the unread inbox snapshot and the parent timeline's inbox message card) keeps the envelope metadata, `subagent_message` and `subagent_result` both publish the delivered title and body as-is (they are messages a subagent hands to the main agent, and no side's `model_output_redaction` is applied), and the `title` of `subagent_result` is this round's task title; the tool card of that call on the subagent's own timeline is still redacted per the subagent's configuration.
- Background-process notices explicitly carry the process_id, device_id, the full starting call's call_id and the outcome recorded at registration; different devices with the same process id can be told apart.
- The source envelope origin is consistent across the unread inbox, the journal, the reminder payload and the timeline, and unchanged after restore and rebuild. It is independent of the semantics of the user message's own origin field.
- The reminder XML of all three model protocols explicitly carries the same source fields, with attributes and bodies correctly escaped, and no other payload ever becomes an XML attribute.
- Redelivering the same source adds no message; a different source is rejected when unread and when read, even with the same title and body.
- A source that is not an object or is mismatched across message kinds is explicitly rejected, without guessing the missing source or parsing the message id or source key.
