---
id: compaction-archive-directory
title: The model looks back at compacted originals through the session's retained-file directory
proves: [CP-20]
edge: [地基：会话留档目录超限后回退]
---

English | [中文](compaction-archive-directory.zh.md)

## Given

A session has a main agent and a subagent, has been successfully compacted several times, and the retained files are spread across several devices.

## When

1. Running continues, and the requests sent to the model are observed.
2. A rewind is made to an earlier run boundary, then running continues.

## Then

- After the summary the model receives a standalone retained-file directory, listing titles, compaction times and readable device-file locators in effective journal order.
- On exceeding the limit, the earliest and the most recent segments are kept, and the omission marker carries the exact item count and the deduplicated device directories.
- After a rewind the directory is recomputed by the effective history, and the device files already written are kept.

## Glossary

- **Compaction retained-file directory**: an index for the model to look back at history by title and device-file locator.
