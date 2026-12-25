---
id: bash-foreground-budget-device
title: The run device hands back results by the foreground budget and manages the same process group
proves: [DV-18, DV-19]
edge: [执行设备环境：`exec_shell` 声明了 `background_on_budget` 且预算内退出, 执行设备环境：`exec_shell` 声明了 `background_on_budget` 且到预算仍在跑, 执行设备环境：转到后台的命令里再起了子进程，然后停止]
---

# The run device hands back results by the foreground budget and manages the same process group

English | [中文](bash-foreground-budget-device.zh.md)

## Given

A real POSIX run device is used. Requests are sent through its private connection, explicitly declaring `background_on_budget: true`.

## When

1. Execute a command that exits within the budget.
2. Execute a command that first records its own PID and prints text, then waits for a release signal. At the budget deadline a process id and log path are obtained. After release, the command continues from where it was, records the PID and produces the remaining output.
3. Another call spawns a child process in the same group. After that command moves to the background at the budget, stop it by the process id the device hands back.

## Then

- Exiting within the budget hands back the exit code, the output, a truncation declaration and `backgrounded: false`, with no process id or on-disk log.
- At the budget it hands back `backgrounded: true`, `reason: budget`, the process id, the log path and output of bounded length. The device reports no timeout. The PID is the same before and after the move to the background, the original sandbox stays in effect, and later logs follow the existing output.
- The process moved to the background is the leader of an independent session and process group. After the stop succeeds, the whole group and the child processes have exited, and the device can still go on answering requests.

## Glossary

- **Process group**: the operating system puts the leader and the child processes in one group, and the device can send a stop signal to the whole group that is still under its own management.
