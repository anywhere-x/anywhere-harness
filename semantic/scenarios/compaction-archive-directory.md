---
id: compaction-archive-directory
title: The model looks back at compacted originals through its own retained-file directory
proves: [CP-20]
edge: [地基：代理留档目录超限后回退]
---

English | [中文](compaction-archive-directory.zh.md)

## Given

A session has a main agent and a subagent, has been successfully compacted several times, and the retained files are spread across several devices.

## When

1. A subagent compacts its history while the main agent is running. Inspect each agent’s context both during the run and after it ends, then fork and restore the session.
2. A rewind is made to an earlier run boundary, then running continues.

## Then

- Each directory contains only its agent’s own archives. The main agent keeps its usage baseline when a child compacts. A main agent with no compaction has no directory reminder, including after fork and restore.
- After the summary the model receives a standalone retained-file directory, listing titles, compaction times and readable device-file locators in effective journal order.
- On exceeding the limit, the earliest and the most recent segments are kept, and the omission marker carries the exact item count and the deduplicated device directories.
- After a rewind the directory is recomputed by the effective history, and the device files already written are kept.

## Glossary

- **Compaction retained-file directory**: an index for the model to look back at history by title and device-file locator.
