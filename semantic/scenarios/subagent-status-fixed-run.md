---
id: subagent-status-fixed-run
title: After the subagent appends records and gets a follow-up, the original cursor keeps reading the fixed run
proves: [BL-24, BL-25, BL-26]
edge: [工具与权限：子代理被续发另一项任务]
---

English | [中文](subagent-status-fixed-run.zh.md)

## Given

The main agent owns a subagent that is working. The committed work record exceeds one page, and contains one long report with multi-byte characters.

## When

1. The main agent reads the first page of that run's history. After the subagent appends a work record, the main agent first continues the original cursor, then reads the history again.
2. The subagent completes the run. The main agent reads this run's summary and history, and reads the long report to the end in segments by record id.
3. The subagent receives a follow-up and completes a new run, updating the Todo at the same time. The main agent reads the latest history, then continues checking by the old cursor, the old record id and the old run id respectively.

## Then

- The read upper bound of the original cursor stays unchanged. Reading the history again can see the appended record.
- The report segments join up by character position, and once connected can be parsed as complete safe JSON.
- The latest history echoes the new run id and the previous run id. The old cursor reads to the end of the original run, the order is stable, and the records' run id is consistent.
- When the run id is omitted, the old record still locates its original run by its own id. When a mismatched run id is given explicitly, `item_not_found` is returned.
- When the summary is read by the old run id, the run information belongs to the old run, and the Todo count comes from the current status.

## Glossary

- **Read upper bound** means the coordinate of the last record fixed at the first read.
