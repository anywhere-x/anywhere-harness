---
id: timeline-long-compaction-text
title: History keeps a long compaction summary in full with no preview bound
proves: [V-13, SV-02, SV-03]
---

English | [中文](timeline-long-compaction-text.zh.md)

## Given

The handover summary written by a successful compaction is long: far beyond the former 4096-byte tool preview, and beyond the former 40960-byte compaction allowance as well.

## When

1. After the compaction commits, the product reads this run's history details by run id.
2. The product reads the disconnected catch-up's commit projection, and receives the update of this commit in the event stream.

## Then

- The summary in all three places — history details, catch-up projection and event stream — is byte for byte equal to the original text written, with no ellipsis and no length bound.
- The same session's tool result keeps the preview TL-19 left after offloading its full text; that preview is a fact of the journal, not a clip of the projection.

## Glossary

- **handover summary**: the summary a successful compaction writes, read back on the timeline's compaction card.
