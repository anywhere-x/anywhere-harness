---
id: message-metadata
title: Product message metadata is kept in unread and read cards and does not enter the model
proves: [IB-12, IB-03, IB-04, SK-03, SV-07, SV-08]
edge: [地基：产品声明自由消息元数据并在读入前后重试、恢复和重建]
---

English | [中文](message-metadata.zh.md)

## Given

The product sends a message to an existing agent, declaring self-defined message metadata containing nested objects, arrays, Chinese, booleans and nulls. Message metadata is independent of the body, the source envelope and the configuration.

## When

1. The product sends the message and observes the unread inbox before intake; retries with the same request id and the same message metadata, changing only the object key order; then retries with different message metadata while it is still queued.
2. After the agent intakes the message, the product observes the timeline; a same-id resend after intake is a new input, and that message's model input is then checked.
3. Reopen the persistent storage, rebuild the views and archive-restore the session; fork the read history, then check the message cards.
4. Send requests with no message metadata, an explicit null, an empty object and illegal message metadata respectively; a machine delivery declares both a source envelope and message metadata, and they are checked after intake.

## Then

- Unread inbox entries and read timeline cards keep message metadata as it is; still consistent after recovery, view rebuild, archive restore and forked history.
- A same-id input while queued: the object key order of the message metadata does not affect idempotency, and the original receipt is returned; when the metadata changes there is no re-delivery — the original receipt is returned and the first is kept, producing no second message. Once an input is read in or withdrawn, a same-id resend is executed again as a new input, with each one's message metadata kept independently on its own card.
- Omitted and explicit null both mean not declared, and the public read surface carries no message metadata; an empty object is kept. Non-objects, non-string object keys and non-standard JSON nested values are rejected, producing no message.
- The model input, kernel messages and reminder attributes contain no message metadata; message metadata changes no permission, scheduling, wake or run origin.
- A machine delivery's source envelope keeps its original strict semantics, and its message metadata is kept independently on the card's outer layer, not mixed into the reminder payload.

## Glossary

- **Message metadata**: the message-level JSON object `metadata` defined and interpreted by the product; the engine only saves and passes it through.
