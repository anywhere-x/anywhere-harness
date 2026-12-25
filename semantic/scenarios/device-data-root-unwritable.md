---
id: device-data-root-unwritable
title: An unwritable data root: process logs carry no path, materialising media fails explicitly, nothing is written elsewhere
proves: [DV-20, BP-12, SK-11]
edge: [执行设备环境：数据根所在磁盘只读、目录建不出来]
---

# An unwritable data root: process logs carry no path, materialising media fails explicitly, nothing is written elsewhere

English | [中文](device-data-root-unwritable.zh.md)

## Given

Reproduce with a real engine process plus a scripted model service. The local device's **data root** is a
directory that is read-only for the device process: the device cannot create `process-logs/` or `media/` in it.
The working root is another, writable directory. The tool manifest includes `Bash`.

## When

1. The user sends a message with an image, and the device the current workspace references declares this
   read-only data root.
2. Start another run; `Bash` runs a command that moves to the background (the budget is set small): the command
   writes a marker file in the working root and keeps running, waiting for an external release before exiting.
3. After the release the process exits, and the agent that launched it receives the outcome notice.
4. Inspect three places: the read-only data root, the working root and the engine's own data directory.

## Then

- The message with the image is **not accepted**: the interface rejects it with an explicit error saying the
  device could not complete image materialisation; the message does not enter the journal, and the image data
  appears in no response (SK-11, DV-20).
- The command that moved to the background launches and runs as usual until the release. In `tool.ended`'s
  background-process declaration `log_path` is the empty string (meaning not written to disk), and the body
  carries no `Log path` line but keeps the process id and the background-move explanation (BP-12).
- The outcome notice is delivered as usual: it declares the process outcome and exit code, writes the log path
  as unavailable, and does not fake a path (BP-12).
- No directory or file is newly created inside the read-only data root; neither `process-logs/` nor `media/`
  appears in the working root or the engine data directory. The log is not silently written elsewhere (DV-20).

## Glossary

- **Data root**: the runtime data directory the product hands down in the device list; in this scenario it is
  read-only for the device.
- **Working root**: the workspace's `path`, the command's working directory; separate from the data root.
- **Not written to disk**: the device could not open the log file, and the launch declaration says so explicitly
  with an empty `log_path`.
