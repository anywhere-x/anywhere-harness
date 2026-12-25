---
id: manual-compaction-small-context
title: When the originals fit in the reserve budget at manual compaction, it closes directly
proves: [CP-03, CP-12, CP-16]
edge: [地基：主动压缩时全部活条目可放进保留预算]
---

English | [中文](manual-compaction-small-context.zh.md)

## Given

The agent is idle and the current context already has a question and an answer. The user submits a manual compaction request.

## When

1. The reserve budget is first made exactly equal to the total estimated tokens of the live entries, and the manual compaction request is intaken and the run advanced.
2. A new compaction request is then submitted with a budget one token less than the total.

## Then

- The first request keeps all the originals, with no summary call and no device retained file. The journal and timeline deliver `skipped` under the original request id, with `reason` being `Context fits within the reserve budget. Compaction was skipped.`. The compaction-only run winds down normally.
- The second request uses the normal compaction flow; the model receives the originals before the cut point and generates a summary.

## Glossary

- **Reserve budget**: the number of tokens reserved for originals after one compaction.
