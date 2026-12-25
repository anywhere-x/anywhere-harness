---
id: folded-context-body-release
title: Compaction releases folded bodies and keeps takeover recovery complete
proves: [V-11, CP-04, CP-07, V-03, AR-08, S-07, V-26]
edge: [地基：已折叠上下文条目再次投影或接管恢复, 地基：重复压缩清空旧摘要并在归档后恢复]
---

English | [中文](folded-context-body-release.zh.md)

## Given

The session already has user messages, background, model answers and tool results; the messages carry original times, fact reminders and tool elapsed times; the current step may have a committed terminal state but not yet ended.

## When

1. Earlier messages are compacted, keeping the tail originals; compaction is repeated, overwriting the previous summary.
2. The folded messages are projected repeatedly, the views are cleared and rebuilt from the journal, then the session is archived and restored.
3. A new executor takes over a step not yet ended and reads model answers and tool results folded just now; zero elapsed time, a missing dispatch row and an interruption reminder are also verified.
4. Ordinary preparation, compaction input, export and usage statistics still read the active messages.

## Then

- The bodies of folded entries are SQL NULL while coordinates and state are kept; active entries' complete messages are unchanged field by field, and the body of an earlier summary is also released.
- Repeated compaction, projection, rebuild and archive restore do not let folded bodies accumulate again; incremental results match the rebuild.
- Ordinary takeover continuation obtains complete terminal-state messages from the consistent committed views, including original times, reminder times, interruption notes and tool elapsed times. Elapsed time is consistent with the dispatch and end facts of the same call, and when the dispatch fact is missing elapsed time stays unknown. The journal read count of ordinary takeover is zero.
- Active reads keep their original path, reading no journal and adding no per-step summary check; the assistant context identity still exists only in run memory.

## Glossary

- **Folded entry**: a context message entry replaced by a summary, whose state is folded and whose body is empty.
- **Takeover continuation**: after a new executor obtains the original run's execution right, continuing the run from the consistent committed views.
