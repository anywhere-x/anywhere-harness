---
id: process-log-retention-on-open
title: On opening a new process log, expired files are cleaned up under the request's data root
proves: [BP-12, DV-20]
edge: [执行设备环境：落盘文件超过 7 天]
---

English | [中文](process-log-retention-on-open.zh.md)

## Given

A real local Rust device receives the data root in every request that starts a background process. A background process has already written the first segment of a log and is waiting to continue output. Another round uses the same device process, two independent data roots and one shared working root.

## When

1. Rename the active log and set its modification time to 7 days and 1 hour ago. Put in two ordinary logs over 7 days old, one ordinary log 1 hour short of 7 days, a non-log file and a symbolic link pointing at it. The ordinary logs total over 200 MiB in all, falling below the threshold once the overdue items are deleted.
2. Open a new log in the same data root. Read an ordinary log by path through the device, then let the original process continue output and exit.
3. In another round put one overdue log in each of the two data roots. The two starts use the same independent working root, specifying data root A and B respectively. After each start check the logs and the cleanup result.

## Then

- Overdue ordinary logs in the same data root are cleaned up when the new log is opened, and the device's read by the original path returns `PATH_NOT_FOUND`. The newer log is still readable, and the non-log file and the symbolic link are kept. Only overdue ordinary logs are cleaned up, the remaining ordinary logs' size is below the threshold, and the newer log keeps its original size.
- The renamed active log keeps its earlier bytes, and the original process can still append and exit normally.
- When starting on A only A's overdue log is cleaned up, and B's directory still contains only the original overdue log. When B is then specified, B's overdue log is cleaned up. The two start receipts' paths lie within A's and B's `process-logs/` respectively, and after exit each path and content is still correct, with no log directory produced in the working root.

## Glossary

- **Active write handle**: a log write handle the device still holds, able to keep writing to the same file after the log is renamed.
- **Data root**: the run-data landing spot this request specifies. In this scenario the working root serves as the command's working directory.
