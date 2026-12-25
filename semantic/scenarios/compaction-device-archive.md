---
id: compaction-device-archive
title: The compaction archive is written before the context is replaced
proves: [CP-03, CP-06, CP-08, CP-09, CP-18, CP-19, DV-20]
edge: [地基：压缩留档写入失败或被停止, 地基：成功留档后、流水提交前崩溃]
---

English | [中文](compaction-device-archive.zh.md)

## Given

The agent has several rounds of history and a current device, and the history is long enough to generate a summary. The model can read files on the device when it needs to.

## When

1. Generate the summary, archive the context replaced before the cut point to the current device's runtime data directory entry by entry, then commit the successful compaction fact.
2. Another time the archive write fails or is stopped midway through writing; read the agent context, then retry.
3. Interrupt after the archive succeeds and before the successful compaction fact is committed; retry twice with the original context.

## Then

- The archive keeps, entry by entry and by role and type, the readable bodies, tool information and file references before the cut point; content after the cut point is not in the file.
- The successful fact and the model reminder give the same device id and absolute path, and the model can look it back up with Read.
- When the archive write fails or is stopped, the context does not fold; the retry reuses the same file identity.
- An interruption before the commit still leaves the original journal and context, and retrying produces only one successful compaction fact and one archive file.

## Glossary

- **Compaction archive**: the Markdown file on the device holding the model-context entries replaced by the summary.
