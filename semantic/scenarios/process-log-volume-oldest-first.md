---
id: process-log-volume-oldest-first
title: When the process-log total exceeds 200 MiB, files are evicted by modification time
proves: [BP-12]
edge: [执行设备环境：进程日志目录总量超限]
---

English | [中文](process-log-volume-oldest-first.zh.md)

## Given

A real local Rust device has already opened a background-process log being written. The directory holds three other unexpired logs, whose file-name order differs from their modification-time order. The active log's modification time is earlier than these three logs'.

## When

1. Set the log total to exactly 200 MiB, start another background process opening an empty log, and check each file.
2. Enlarge the newest ordinary log so that the total exceeds 200 MiB. At this point deleting one oldest inactive log is enough to come down below the threshold. Open a new log again, and read the original logs by path.
3. Let the original background process continue output and exit, and read the active log.

## Then

- At exactly 200 MiB the three ordinary logs are kept.
- Over the limit, only the earliest-modified inactive log is evicted. The device's read by the original path returns `PATH_NOT_FOUND`, and the other two logs keep their readable bytes and original size.
- The active log with the earlier modification time keeps its original output and receives later appends, and the original process exits normally.

## Glossary

- **Active log**: a log for which the device still holds the write handle.
- **Cleanup threshold**: the 200 MiB cap that triggers the total-volume cleanup before a new log is opened.
