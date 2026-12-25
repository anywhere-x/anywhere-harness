---
id: process-log-digest-v11
title: Under the new device protocol the background-process outcome notification carries the log summary directly
proves: [BP-09]
edge: [执行设备环境：进程输出超过 8192 字节]
---

English | [中文](process-log-digest-v11.zh.md)

## Given

The agent starts a background process directly through a Local Runtime adapter adopting the current device protocol. The device accepts only read positions within the log's range.

## When

1. A background process outputs a short log and exits normally; the waiter delivers the outcome into the agent's inbox.
2. Another background process outputs a log over 8192 bytes with a distinguishable beginning and end, then exits normally.
3. Also verify the outcome notification of an empty log; in all cases call the same production adapter directly.

## Then

- The short log's outcome notification carries exit code 0, the complete log body and the complete log path, with no summary-unavailable notice.
- The long log's outcome notification carries 4096 bytes each at head and tail, the omitted byte count in the middle and the complete log path.
- The waiter reads the head and tail by the final log position the device returned, sending no probe request beyond the log's end.

## Glossary

- **Log summary**: the beginning and end of the log carried directly in the outcome notification; a short log is carried in full.
