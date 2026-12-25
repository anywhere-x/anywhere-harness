---
id: command-tool-outcome-boundaries
title: Tool outcomes when a command exits non-zero, is not handed over, or reaches the foreground budget
proves: [TL-17, DV-18, BP-02]
edge: [工具与权限：命令返回非零退出码, 工具与权限：命令没交出去（设备不可用、起进程失败）, 工具与权限：命令到前台预算还没退出]
---

# Tool outcomes when a command exits non-zero, is not handed over, or reaches the foreground budget

English | [中文](command-tool-outcome-boundaries.zh.md)

## Given

The agent executes three kinds of task through the command tool: the command returns non-zero by itself, the
device cannot receive the command, and a long process exceeds the foreground wait budget.

## When

1. Execute both the non-zero-result call and the device-failure call through the actual tool socket, and read the
   tool-ended row of the same call.
2. Give the long process a short foreground budget, and read the result declaration, the background registration
   and the device process status.

## Then

- When the command really was handed over and returned non-zero, the tool result and the ended row are still
  `completed`, and the output is handed back as is (TL-17).
- When the device did not receive the command, the actual socket writes a single `tool.ended(failed)` with the
  reason and does not fake success (TL-17).
- The foreground budget expiring does not kill the process; the tool ends as `completed` and declares the process
  id; the device is still running it, and the registration row references the same process (DV-18, BP-02).

## Glossary

- **Tool outcome**: whether the tool finished executing, a separate matter from the command's own exit code.
