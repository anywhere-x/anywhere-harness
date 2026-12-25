---
id: historical-process-logs-and-device-errors
title: An unreachable device has an explicit error, and logs stay readable after close-out and restart
proves: [EX-04, BP-01, BP-02, BP-12, DO-13]
edge: [服务接口：旧日志游标遇到 Runtime 变更或原句柄消失, 服务接口：日志输出被截断后原流出现缺口, 服务接口：文件回退观察期间日志再次改写或读取权限撤回]
---

English | [中文](historical-process-logs-and-device-errors.zh.md)

## Given

A command has moved to the background, the device has given the absolute log path, and the launch journal saves
the device and the log position. Another old task has no saved log path.

## When

1. The device connection is refused, times out, or drops while reading the response.
2. The finished task's active registration is deleted, the engine store is reopened, and the task log is read
   again.
3. The device restarts and loses the old process handle; read the original log on the same stable device; the
   current data root may change.
4. Read an old task with no persistent path, verifying separately the case where the original authenticated
   execution environment can still provide the controlled process log, and the case where the original execution
   environment or original handle is no longer available.
5. An active task first writes half a UTF-8 character, the observer waits, then the remaining bytes are written;
   when a gap occurs in the original stream during the wait, explicitly declare the start of the actual
   subsequent bytes.
6. The output reaches 2 MiB and head-and-tail truncation happens; after reading middle bytes at the same non-zero
   cursor of the original stream, make the Runtime change, the original handle disappear or it be replaced by a
   later launch respectively, then keep reading.
7. Start a new file-fallback observation from 0, reading repeatedly and continuing; after opening, rewrite the
   original file, restore the original handle or withdraw file read permission. Also try to open a log file
   snapshot larger than 2 MiB.
8. The bytes, gaps and mode of the original stream and the file snapshot pass through the log entry, HTTP SSE
   and the SDK parser; when there is no body after a gap, the explicit gap frame is passed on too.

## Then

- A connection failure has a structured DEVICE_UNREACHABLE and a safe explanation, leaks no URL or credentials,
  and the product shows by the error code that the current device cannot be connected to.
- The active registration still saves only unfinished tasks; the historical log is read by the device and
  absolute path in the launch declaration, crosses no session or agent, and does not parse tool bodies.
- An archived log, after an engine or device restart, can be opened from 0 as a fixed file snapshot by a caller
  with ordinary file read permission on the original path, explicitly `mode=file_snapshot`; repeated reads and
  continued reads within the same observation use the same physical bytes, and do not switch coordinates because
  the file is rewritten again or the original handle is restored. Exceeding 2 MiB or a length change at open
  reports PROCESS_LOG_UNAVAILABLE explicitly and is not silently truncated. An active task within a narrow read
  range and a historical task on the same Runtime still use the original process.log permission and read no extra
  file; the snapshot re-checks the original file's read permission segment by segment, and an original path
  outside the read range or a permission revoked midway keeps PERMISSION_DENIED.
- An old task with no persistent path uses the original controlled process.log directly when the original device
  and Runtime identity are consistent, requiring no extra process.status; when the original handle explicitly
  does not exist or the identity has changed, it reports PROCESS_LOG_UNAVAILABLE explicitly and does not guess
  the position.
- A non-zero original-stream cursor that meets the file fallback reports PROCESS_LOG_UNAVAILABLE explicitly and
  suggests a fresh open from 0; an established SSE sends an error frame and closes the stream, does not treat the
  original-stream position as a physical file offset, and does not derive coordinates by parsing the truncation
  note.
- A new log response always declares `base_offset`; an original-stream gap is kept as is through the log entry,
  SSE and SDK, the gap signal is not dropped even when the body is empty, and the kept tail can still be read.
- Half a character does not advance the display cursor; the observer waits for subsequent bytes and produces no
  zero-wait busy polling; if the prefix has been lost while waiting, subsequent text uses the new actual start
  and does not mix two segments of bytes.

## Glossary

- Active registration: a background task record that still has no outcome.
- Log position: the absolute path the launching device declares explicitly.
