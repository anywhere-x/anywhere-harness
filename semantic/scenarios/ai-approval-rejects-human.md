---
id: ai-approval-rejects-human
title: An AI approval does not accept a human response at the product's response entry
proves: [SV-06]
edge: [服务接口：`reviewer` 为 `ai` 的审批打到产品答复入口]
---

# An AI approval does not accept a human response at the product's response entry

English | [中文](ai-approval-rejects-human.zh.md)

## Given

Reproduce with a real engine process plus a scripted model service.

One approval is already suspended, and the reviewer on its start row is AI.

## When

1. The product sends this approval to the approval-response entry, giving an approve outcome.

## Then

- The entry rejects it as `INVALID_ARGUMENT`, stating that an AI approval does not accept a human response (SV-06).
- No end row for this approval is written to the journal.

## Glossary

- **approval-response entry**: the entry by which the product ends a human's approval. An approval whose reviewer is AI does not go through here.
