---
id: compaction-format-fallback
title: Keep the last nonempty summary verbatim after three unsuccessful format corrections
proves: [CP-05, CP-17, CP-19]
edge: [地基：摘要连续四次格式不合格]
---

English | [中文](compaction-format-fallback.zh.md)

## Given

The session has history that can be folded, and the device can archive it. The model returns a complete, nonempty response each time, but the title or sections do not match the template.

## When

1. Start compaction and inspect the initial template, the history prefix and the final reminder in each correction request.
2. Return four different invalid summaries in a row, read the compaction journal entry and continue the conversation.
3. During another compaction, return a valid summary after a correction request.

## Then

- The initial template includes the title and five sections and explicitly forbids copying the outer code fence. Each correction addresses only the last format error and does not include the invalid response.
- After four responses, the engine requests no further generation. The device archives the history once. The engine commits one successful journal entry, preserving the fourth nonempty response verbatim and its usage. Only the archive metadata contains the generic title and description. The next request uses the original response.
- If a correction succeeds, the engine uses the model's title and body without further correction or a generic description.

## Glossary

- Format correction: asking the model to reformat a complete, nonempty response, not retrying a network failure.
