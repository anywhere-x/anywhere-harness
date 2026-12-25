---
id: process-log-reread-after-end
title: After the process ends, look the complete log back up by the original path in the notification: readable even when the registration is deleted and the handle retired
proves: [BP-09, BP-12]
edge: [执行设备环境：进程结束后模型才想看完整日志]
---

# After the process ends, look the complete log back up by the original path in the notification: readable even when the registration is deleted and the handle retired

English | [中文](process-log-reread-after-end.zh.md)

## Given

The agent moves a command to the background, and the engine starts a waiter for it. The device streams this process's log to
the data root's `process-logs/` and declares the complete log's device path in the start response. The device keeps live processes and a retirement window only in
memory; the on-disk file stays on the device disk.

## When

1. The background process outputs a recognisable piece of content and exits normally. The waiter decides the outcome, deletes the registration row, writes an
   outcome notification into the agent's inbox, the notification carrying the complete log's device path and waking the agent.
2. After being woken the agent begins a new round. The registration row has been deleted by now.
3. Wait from delivery of the closing notification for longer than the device's process retirement window.
4. The model uses that original path carried in the notification to look the complete log back up through the `Read` tool.

## Then

- The registration row is deleted: this process cannot be found in the background-process table.
- The outcome notification carries the complete log's device path, and the path is the one declared in the start response, re-assembled by nobody.
- After the retirement window has passed, a `Read` by the original path in the notification yields the complete content on disk before the process exited.
  The read-back succeeds and creates no process registration anew.

## Glossary

- **Log summary**: the 4096 bytes each at head and tail carried in the outcome notification; carried in full when the total length does not exceed 8192 bytes.
- **Process log on disk**: the log of a process moved to the background is streamed into the data root's `process-logs/`, keeping head and tail under the 2 MiB per-file cap.
- **Retirement window**: the short time the device keeps an exited process's handle in memory; after it only the on-disk file remains.
