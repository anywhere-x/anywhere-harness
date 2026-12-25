---
id: process-summary-unreachable
title: The device is unreachable just as the waiter fetches the summary: the outcome is notified as usual, and the body states that the summary is unavailable
proves: [BP-09]
edge: [执行设备环境：等待者读摘要时设备恰好不可达]
---

# The device is unreachable just as the waiter fetches the summary: the outcome is notified as usual, and the body states that the summary is unavailable

English | [中文](process-summary-unreachable.zh.md)

## Given

The agent moves a command to the background, and the engine registers this background process and starts a waiter for it.
The process on the device has already exited; the outcome (exit code) and the complete log's device path have both been
explicitly handed back by the device. The waiter has not yet read from the device the log summary the outcome notification is to carry.

## When

1. The waiter queries the process status on the device: the device hands back exited.
2. The waiter reads the exit fact from the device: the device hands back the exit code and the complete log's device path.
3. When the waiter then reads the log summary from the device, at that moment the device is unreachable and the summary read fails.
4. The waiter decides the outcome by the exit fact already obtained and settles: it deletes the registration row and writes an
   outcome notification into the inbox of the agent that started it.

## Then

- The outcome notification is written into the inbox as usual: the outcome and exit code are still there, and the body explicitly states that the log summary is unavailable.
- The notification still carries the complete log's device path (the file is on the device and readable after recovery).
- The registration row is deleted; settlement happens only once, neither retrying nor keeping the registration because the summary read failed.
- The outcome and exit code take only the exit fact the device handed back, inferring from neither the log body.

## Glossary

- **Log summary**: the 4096 bytes each at head and tail carried in the outcome notification; carried in full when the total length does not exceed 8192 bytes.
- **Waiter**: the engine-side process-level object waiting for one background process's outcome, neither persisted nor in the journal.
