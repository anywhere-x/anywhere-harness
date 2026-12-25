---
id: timeline-storage-window
title: The storage window of the timeline
proves: [SV-01, SV-02, SV-03]
edge: [服务接口：长历史中只读一页执行或一个版本范围]
---

English | [中文](timeline-storage-window.zh.md)

## Given

An agent has accumulated several runs with a large number of intermediate entries and dividers belonging to no run. Some runs have ended and another is still executing. Timeline entries may update their version at the original coordinates.

## When

1. The product reads an ordinary history page, a paged page with a cursor and a pre-expanded page, then reads details by one run id. It also requests coordinates with no run that can enter the page; another session has only entries with no owning run.
2. The internal publisher reads document changes by this commit's version, while the start of a connection catches up by the client's already-read version; the two respectively go through 0 and the actual committed version.
3. After one history read obtains the version number, another node commits new facts, then let this read continue, with one of the reads using a connection whose default isolation level is `READ COMMITTED`.
4. The agent reads in a waking message whose metadata contains a legal `\u0000` escape, then reads this round's folded page.

## Then

- The database hands at most `runs + 1` run cards to the engine application layer. An ended and folded run delivers only the waking input, the existing MCP tool-source failure notices and the actual tail entry when it is exactly a body. Only a run that is requested to be expanded or enters the page and is unfinished reads its complete process, and details read only the designated run.
- Entries with no owning run enter the page by coordinates. An empty page with a cursor contains none of these entries, and one without a cursor and with no run still carries them. The `agent` echo is decided by whether the response has an earlier cursor, and a designated-run detail carries no `agent`.
- The version lower bound of a publish hint includes that version, and the version lower bound of the opening catch-up excludes that version. Each time only entries matching the range enter the application layer. Selected tool cards are completed by the end row, with fields consistent with the history details.
- A history read in concurrency still returns the version, entries and agent snapshot of the same snapshot. Only the next read sees the new commit, and the connection's default isolation level is still kept.
- The legal message is accepted as usual, the folded page selects the waking input by the exact request id, and the message metadata is returned as it is.

## Glossary

- **run card window**: at most `runs + 1` run cards taken by coordinates in descending order from before the cursor, the extra one used to decide whether there is an earlier page.
- **actual tail entry**: the entry with the largest coordinate among this run's process.
