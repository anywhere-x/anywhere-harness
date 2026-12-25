---
id: process-log-archive
title: Background-process log on disk and the outcome notification: bounded head and tail, summary and path, cleanup per root
proves: [BP-09, BP-12, DV-20]
edge: [执行设备环境：进程结束后模型才想看完整日志, 执行设备环境：进程输出超过 8192 字节, 执行设备环境：等待者读摘要时设备恰好不可达, 执行设备环境：落盘文件超过 7 天, 执行设备环境：进程日志达到单文件上限, 执行设备环境：改写日志时写入失败, 执行设备环境：进程日志目录总量超限, 执行设备环境：设备在进程运行中崩溃重启, 执行设备环境：数据根所在磁盘只读、目录建不出来]
---

# Background-process log on disk and the outcome notification: bounded head and tail, summary and path, cleanup per root

English | [中文](process-log-archive.zh.md)

## Given

Reproduce with one real engine process plus a scripted model service. The current device `dev-1`
declares a data root and a working root (two different directories); the tool manifest has `Bash` and `Read`.

## When

1. `Bash` runs a command that will move to the background (budget set small): under the data root's `process-logs/`
   a log file carrying the process id and the start timestamp appears; while the process keeps producing output it is appended in a stream.
   Several processes produce output at the same time, and the same process's stdout and stderr are both collected continuously.
2. The process output exceeds 5 MiB, or at the move to the background existing output over 2 MiB is made up in one go:
   once the single file reaches 2 MiB it is rewritten as the 256 KiB beginning, one line of truncation note stating the number of bytes discarded this time,
   and the last 1 MiB, and appending then goes on; when the cap is reached again the original beginning and the latest output are still kept.
3. A rewrite fails: the log write handle is closed, the process and in-memory output collection continue, and the outcome can still be decided.
   When the log's published path is replaced, later appends and rewrites still operate only on the original write handle.
4. After the process ends, the agent that started it receives the outcome notification: the body keeps the outcome, the exit code,
   the log summary of 4096 bytes each at head and tail, and the log's device path.
   A summary of output under 8192 bytes is carried in full; above that the omitted byte count is marked between head and tail.
5. The registration row is deleted and the device retirement window has passed: the kept log can still be read by the original path with `Read`;
   a truncated log, read through `process.log`, explicitly declares itself incomplete. At exactly 2 MiB and after several truncations,
   the same original-stream coordinates still point at the same byte before and after retirement, and the end position in the status keeps the original output's cumulative length;
   when reading the head up to the gap the head is handed back first, and the next segment explicitly jumps with a larger `base_offset` to the kept tail,
   treating the truncation note neither as original output nor passing the file's physical offset off as original-stream coordinates. When a rewrite failure makes the byte mapping
   unconfirmable, a retired read explicitly skips the unconfirmable part. A command that finishes within the foreground budget creates no new log file.
6. Before each new log file is opened, the device first cleans up, under this request's data root, the logs
   whose modification time exceeds 7 days, then, when the log total exceeds 200 MiB, evicts the earliest-modified files.
   Expired files and excess files added between two opens are also cleaned up; both cleanups skip logs that still hold
   a write handle, even if the log is renamed, or the main process has exited while the output pipe is not yet closed.
   Live-file occupation and continued growth after opening can make the total temporarily exceed 200 MiB, cleaned up at the next open.
7. Query the device capabilities. The capability report carries no data root. Tool-result full text and compaction records take no part in process-log cleanup.

## Then

- A single new log file does not exceed 2 MiB, the 256 KiB head is kept as is, and the end is the latest output;
  the truncation note contains the number of bytes discarded this time, and a truncated log explicitly declares itself incomplete.
  The Rust device's active read window keeps the most recent 1 MiB, positions still cumulative by the original output; the head and tail
  reads after retirement keep the original-stream coordinates, the gap is explicitly skipped, and the truncation note appears only in the log file (BP-12).
- The outcome notification still carries the summary and the original path itself; a rewrite failure does not block the outcome notification.
  Looking the path back up is unaffected by the registration row and the retirement window, and what is read is the log kept under the cap (BP-09, BP-12).
- Cleanup expires by modification time first, then evicts the oldest files; when enough evictable files exist it comes down below 200 MiB,
  logs still holding a write handle are kept and keep being written, and an evicted path returns file-not-found (BP-12).
- Run data is isolated per data root, and log cleanup touches neither tool-result full text, compaction records nor the working root (DV-20).

## Glossary

- **Log summary**: the 4096 bytes each at head and tail in the outcome notification; carried in full when the total length does not exceed 8192 bytes.
- **Process log on disk**: the log of a process moved to the background is streamed into the data root's `process-logs/`,
  keeping head and tail under the per-file cap, and performing expiry and total-threshold cleanup.
- **KiB, MiB**: binary byte units, 1 KiB = 1024 bytes, 1 MiB = 1024 KiB.
