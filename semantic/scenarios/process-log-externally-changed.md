---
id: process-log-externally-changed
title: A published process log is changed externally: the device stops writing that file, and the process and the outcome notification are unaffected
proves: [BP-12, BP-09]
---

# A published process log is changed externally: the device stops writing that file, and the process and the outcome notification are unaffected

English | [中文](process-log-externally-changed.zh.md)

## Given

Reproduce with one real engine process plus a scripted model service. The device declares a writable data root, with the working root separated from the data root.
The tool manifest has `Bash`. A command has already moved to the background, its log file lies under the data root's `process-logs/`,
the device holds that file's write handle, and the process goes on producing output.

## When

1. `Bash` runs a command that will move to the background: it first outputs a recognisable beginning, and after an external release outputs an ending and exits.
2. While the process waits, an external party truncates the published log file to zero bytes, then appends a segment of bytes that are not the process's output.
3. After the release the process outputs its ending and exits, and the agent that started it receives the outcome notification.

## Then

- After the external change, the log file is no longer appended to by the device: the process's ending output does not appear in the file,
  the file holds only the externally written content, and the device neither reopens by path nor overwrites the external change (BP-12).
- The process goes on running until exit; `process.log` still hands back the beginning and the end by the original output stream's cumulative coordinates,
  unaffected by the file change, and the read stream closes out normally (BP-12).
- The outcome notification is delivered as usual: it keeps the outcome, the exit code, the original published path and the log summary, the summary coming from the device's in-memory output
  and not from the changed file (BP-09, BP-12).

## Glossary

- **Published log**: the on-disk file that `log_path` in the start declaration points at when moving to the background.
- **External change**: a file change not written by the device, for example being truncated or appended to by another process.
- **Log summary**: the 4096 bytes each at head and tail of the process output in the outcome notification; carried in full when the total length does not exceed 8192 bytes.
