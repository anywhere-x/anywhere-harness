---
id: timeline-long-compaction-text
title: History keeps a long compaction summary in full, still bound by the compaction card's own bounded preview
proves: [V-13, SV-02, SV-03]
---

English | [中文](timeline-long-compaction-text.zh.md)

## Given

The handover summary written by a successful compaction exceeds the tool result's preview cap (4096 bytes) but is within the compaction card's own preview allowance (40960 bytes).

## When

1. After the compaction commits, the product reads this run's history details by run id.
2. The product reads the disconnected catch-up's commit projection, and receives the update of this commit in the event stream.

## Then

- The summary in all three places — history details, catch-up projection and event stream — is byte for byte equal to the original text written, with no ellipsis, and its length does not exceed the compaction card's preview allowance.
- When the summary exceeds the compaction card's preview allowance, it is still truncated at a UTF-8 character boundary with an ellipsis added, not stored without bound.
- The message body of a tool result in the same session is still a bounded preview at the tool preview cap, unaffected by the compaction card's allowance.
