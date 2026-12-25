---
id: compaction-request-prefix
title: The summary call reuses the ordinary model request prefix before the cut point
proves: [CP-03, CP-04, CP-05]
edge: [地基：普通模型请求超长，摘要复用切点前的请求前缀]
---

English | [中文](compaction-request-prefix.zh.md)

## Given

The ordinary model request has already been sent to the provider using the effective system prompt, tool declarations and the original history. Earlier messages can be folded, and the latest user message is kept as-is.

## When

1. The provider reports a context overflow, and the Runtime issues the summary request after the failed step is safely wound down.
2. The ordinary, summary and recovery requests sent are recorded. The provider briefly rejects one summary request, then returns a summary body and an unexpected tool call.
3. In another compaction, the provider returns only an unexpected tool call.

## Then

- The summary's system prompt and tool declarations are identical to the ordinary request. The same Provider projection sends, in order, the original structured messages before the cut point, appending only the summary reminder at the end. The protocol disables new tool calls.
- A summary retry uses the same input and tool declarations. The recovery request uses the same system prompt and tool declarations, sending the summary, the messages kept as-is from the cut point on, and the compaction-point reminder.
- Unexpected tool calls are always discarded. A summary containing a valid body completes as usual, and one with only tool calls fails as an empty summary. Both cases keep the usage returned by the provider.

## Glossary

| Term | Definition |
|---|---|
| Request prefix | The projection of the system prompt, tool declarations and the opening stretch of messages that the provider receives |
| Summary reminder | The summary instruction used only by the summary call, placed after the original text before the cut point |
