---
id: process-log-rewrite-io-error
title: After a write error in a log rewrite, output keeps being collected and the process outcome is recorded
proves: [BP-09, BP-12]
edge: [执行设备环境：改写日志时写入失败]
---

English | [中文](process-log-rewrite-io-error.zh.md)

## Given

The device's log collector holds a log with an absolute path, and the on-disk file is one byte short of the cap. The fixture makes the write descriptor read-only before the rewrite, and the original file and output pipe remain readable. There is also a separate engine fixture, running a background command with a real device.

## When

1. Receive one byte from the process output pipe, triggering a rewrite and receiving a file write error. Then receive another segment of output, and handle the process exit.
2. In the engine fixture, rewrite the already published log file from outside the device so that the device stops writing to disk. Let the background command continue output and exit, and let the engine read the output and the exit fact.

## Then

- The rewrite error makes the collector abandon the log write descriptor and declare the on-disk copy incomplete. The published log path and the original file content stay unchanged.
- The pipe's later output stays in the memory window, byte positions cumulative by the original output. The outcome records the exit fact and exit code. The device does not pass on-disk bytes it cannot confirm off as a retired archive readable by the original coordinates.
- After the device stops writing to disk, the engine still notifies the process outcome and log path in the original format, the summary coming from the actual process output. The observation stream hands bytes back by the original output coordinates and reports the exit.

## Glossary

- **Rewrite**: when the log file reaches the cap, the device replaces the original file's body with the kept head and tail and a note.
