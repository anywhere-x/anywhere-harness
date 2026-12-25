---
id: subagent-observation-history
title: The list stays short, the work record pages by a fixed run, and the complete body is expanded
proves: [BL-18, BL-20, BL-23, BL-24, BL-25, BL-26]
edge: [工具与权限：列表翻页期间子代理状态改变, 工具与权限：子代理被续发另一项任务, 工具与权限：工作记录超过一页，工具结果超过一段]
---

English | [中文](subagent-observation-history.zh.md)

## Given

The main agent already has several subagents. One of them has completed several runs, and the latest run leaves several pages of work record and a Unicode body exceeding the single-segment quota.

## When

1. The main agent pages through the subagent list, and during paging one subagent changes run status.
2. The main agent reads one subagent's summary, expands the body using the record id, and then reads all record pages of that run.
3. During the record paging the subagent appends work and starts another task; the main agent continues reading with the original cursor.
4. The main agent checks earlier work by the previous run id.
5. The subagent's two tools complete in an order different from dispatch; another tool result has its full text saved elsewhere because it exceeds the limit, and afterwards a full-text save failure and a partial Read appear.

## Then

- The list has only the task, the status and one work preview, without the latest three steps or the complete to-do; existing identities do not repeat and are not missed because of a status change.
- The summary echoes the actual run id, and the latest work can be expanded directly by record id; the historical run information is separate from the current run status.
- The work record is read to the end in time order; the old cursor always belongs to the original run and the read upper bound, without mixing in the follow-up task or work newly added outside the upper bound.
- The single safe JSON body, once its segments are joined, restores the complete content; Unicode characters are not corrupted, and the remaining content and the position to continue from are explicit.
- An old task can continue to be checked by the explicit previous run id.
- The latest work is selected by the fact of the last update; when the original tool result has its full text saved elsewhere the file reference is kept, a save failure is explicitly unavailable, and a partial Read result keeps the byte range; the end of record segmentation does not pass itself off as the original data source having been read to the end.

## Glossary

- **Read upper bound** means the coordinate of the last record fixed when this round of reading starts.
