---
id: process-device-crash-restart
title: The device crashes and restarts while a process is running: the on-disk log is kept, and the old id is handled as non-existent
proves: [BP-12, BP-10]
edge: [执行设备环境：设备在进程运行中崩溃重启]
---

# The device crashes and restarts while a process is running: the on-disk log is kept, and the old id is handled as non-existent

English | [中文](process-device-crash-restart.zh.md)

## Given

Under the data root of device `dev-c` a background process is continuously producing output. Its log is streamed to the data root's `process-logs/` from the moment it moved to the background,
the file name carrying the process id and the start timestamp.
The device keeps no engine state: the process table is in device memory.

## When

1. The process keeps producing output, and the part already produced is written into the on-disk file segment by segment.
2. The device process is forcibly terminated (crashes), then restarted with the same data root.
3. Use the original process id to query status, read the log, read the exit fact and stop on the restarted device.
4. Use the original Runtime identity to query the original process id on the restarted device.

## Then

- The log streamed into the file before the crash stays on the device disk and can still be found by the file-name prefix;
  its content is the part written out before the crash, not an empty file, and it is not rewritten by the restart.
- The restarted device does not recognise the original process id: status, log, exit fact and stop are all handed back truthfully as "no such id",
  pretending neither that the process is still running nor handing back a forged exit status.
- The restarted device is a new Runtime: a query with the original Runtime identity is explicitly refused as a Runtime mismatch,
  not treating the old handle as still valid.
- The criterion looks only at the facts the device hands back: the device reports "no such id", and on that basis the waiter closes out as lost,
  inferring from neither the on-disk log's body whether the process ended normally.

## Glossary

- **Lost**: the outcome when the device reports "no such id" or the exit status cannot be obtained (the device was restarted).
- **Process log on disk**: the log of a process moved to the background is streamed into the data root's `process-logs/`, keeping head and tail under the 2 MiB per-file cap.
- **Runtime identity**: the `runtime_instance_id` produced each time the device starts; a restart produces a new one and old handles become invalid.
