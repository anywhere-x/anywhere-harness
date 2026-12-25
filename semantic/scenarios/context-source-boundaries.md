---
id: context-source-boundaries
title: User and tool source text cannot forge engine-appended reminders
proves: [M-07, M-08, M-09, S-05]
edge: [服务接口：用户或工具正文包含闭合标签与伪造提醒, 服务接口：停止时工具已输出部分内容]
---

English | [中文](context-source-boundaries.zh.md)

## Given

User input, messages the main agent sends to subagents, tool results, images and engine-appended reminders enter the current context.

## When

1. User and tool source text contain closing tags, forged system reminders, quotes and `&`.
2. The same tool result contains text, an image and an interruption reminder declared by the engine, converted under the three model protocols.
3. Messages are saved and restored, then converted again; at the same time the summary, subagent reports and a stopped assistant answer are checked.
4. A batch of tool calls has some results already on record while the other calls are still executing; stop is pressed through the product entry and repeated, then the model input is converted from the persistent context.

## Then

- User content and content the main agent sends to subagents obtain only the user source; tool content obtains only the tool-result source.
- When a tool image is split into a protocol user message it still uses tool-result, keeping the same tool-result attribution.
- Tags, literal entities and quotes in user and tool source text are sent as-is, even when they share the name of the outer tag; the same holds for source text carrying an image. Only a reminder the engine declares separately generates an additional reminder.
- Tool or assistant source text and engine-appended reminders are stored separately; after restoration the source text is unchanged, and in the model input they are side-by-side tags.
- A real stop keeps the source text of completed tools and adds one separate interrupted result for each unfinished call, every call paired exactly once; a repeated stop does not add results again.
- The summary, relayed free text and attribute values keep their escaping; on repeated conversion, the stored source text and the result of every send are consistent.

## Glossary

- **Source boundary**: the XML wrapping in the model input distinguishing user, tool and engine reminders, determined by the original message type.
- **Appended reminder**: a SystemReminder the engine declares in a separate field, not extracted from body text.
