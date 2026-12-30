---
id: timeline-card-keeps-long-text
title: Long user messages and tool arguments reach the timeline in full
proves: [V-13, CF-30]
edge: [地基：超长用户消息、超长工具参数或大体积压缩摘要提交]
---

English | [中文](timeline-card-keeps-long-text.zh.md)

## Given

A session runs with a tool-result limit in effect. The model calls `Write` with a 30 KB file body in `arguments.content`; the user has sent a 20 KB message; the model also calls a tool that returns 120,000 characters. In one step the configuration lists a word for model-output redaction, and a tool argument contains that word.

## When

1. The run ends. The product reads the timeline opening screen, pages the history, and reads the run's detail by run id.
2. The product receives the same commits over the event stream.
3. The session is rewound to before the run and the views are rebuilt from the journal.

## Then

- The `Write` card's `arguments.content` is the complete 30 KB with no ellipsis; the user message card's body is the complete 20 KB with no ellipsis (V-13).
- The long tool's card body is the preview the tool-result limit left after offloading the full text, followed by the full-text reference reminder; that length was decided when the result was committed, and the projection shortens nothing further (V-13, TL-19).
- In the step that lists a redaction word, the argument field that contains the word is replaced whole by `[redacted]`, and the replaced text is published at its full length — the replacement is not cut short (CF-30).
- The opening screen, the history page, the run detail and the event stream carry the same card content (V-13).
- After the rewind and rebuild, the card is byte for byte the one committed before (V-13, V-03).

## Glossary

- **tool-result limit**: the configured bound on a tool result's text preview, beyond which the full text is offloaded and a reference is handed back.
- **offloaded preview**: the text a tool result keeps in the journal after its full text was written to the device.
