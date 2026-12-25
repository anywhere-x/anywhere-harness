---
id: timeline-tool-card-hydration
title: Tool results enter the tool card with the commit, and all outward reads share the projection
proves: [V-13, V-26, J-02, SV-01, BL-26, BL-28]
---

English | [中文](timeline-tool-card-hydration.zh.md)

## Given

The session has ended and not-yet-ended tool calls. The end rows carry complete tool messages, some calls also carry tool-declaration fields such as a file-writing `file_change` or a background-process declaration; the results may already have been offloaded per the tool-result budget into a preview and a full-text reference.

## When

1. Complete an ordinary call, a file-writing call with a file-change declaration and a call declaring zero elapsed time; keep one dispatched, unfinished call besides.
2. Read the tool card through the history interface, the event stream and the opening-screen document respectively, checking that the card and the committed tool result belong to the same revision.
3. The main agent lists its own subagents, views progress and history, and expands the same tool record in segments; the record contains credential-like samples, full-text references and read ranges, and after the card is updated mid-read the old cursor continues.
4. Manufacture a missing tool-card projection, a corrupted summary or attribution, and an unsupported persistent format, then read through the readers above respectively.

## Then

- The tool card and the public result are updated in the same transaction, and incremental and rebuilt results agree. The card keeps the approval, wait, title, arguments and supersession relation.
- Each outward reader obtains the same tool card and revision from the committed views, and the number of journal reads on the ordinary call chain is zero. The result includes the declared tool message, public fields such as `file_change`, and the preview, attachments and full-text reference where applicable. Internal source coordinates stay inside the engine. An unfinished call is shown per its committed state.
- Subagent entry details are redacted per the whitelist, serialised in order and digested, and the segments concatenated give the complete safe content. When the card or the safe content changes, the old cursor is explicitly invalidated.
- When the projection is missing or the summary or attribution is corrupted, the whole read reports storage corruption. When the persistent format is unsupported, a format error is returned explicitly. Errors carry only error codes and explanations allowed to be public.

## Glossary

- **End row**: the `tool.ended` row of a tool call in the journal, containing the tool message and the tool-declaration fields.
- **Projection**: the directly readable tool card the committer generates from the current facts.
- **Public fields**: the fields of the end row, other than device-path resolution facts, that appear on the outward tool card.
