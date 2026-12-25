---
id: subagent-status-committed-details
title: The main agent reads a subagent's work record to the end from the committed views
proves: [BL-26, BL-28, V-26]
---

English | [中文](subagent-status-committed-details.zh.md)

## Given

The main agent has a subagent that is working. The subagent commits a long report, tool arguments and tool results. The tool result declares the byte range of a Read.

## When

1. The main agent queries the subagent summary and history when the ordinary observation cannot read the journal.
2. The main agent expands a tool entry by record id.

## Then

- The summary and history return the committed work record of the same run.
- A single detail keeps the complete tool arguments and result body, and echoes the declared byte range of the Read.
- The query process always uses the committed views.

## Glossary

- **Committed view**: a readable result maintained in the same transaction as the journal.
