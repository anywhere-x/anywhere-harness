---
id: bash-foreground-budget
title: Bash's foreground budget: a fast command returns at once, a slow one moves to the background and is registered
proves: [DV-18, BP-02]
edge: [执行设备环境：前台运行的命令中途转到后台]
---

# Bash's foreground budget: a fast command returns at once, a slow one moves to the background and is registered

English | [中文](bash-foreground-budget.zh.md)

## Given

A real engine connects to a local run device and a scripted model service. The model has `Bash` and `Read`.

## When

1. The model uses `Bash` to run a command that exits within the budget. It deliberately prints a line that looks like a moved-to-background notice.
2. The model uses `Bash` to run a command that waits for a release signal, providing `intent`. The command first prints some text and still has not exited at the budget.
3. The model takes the log path from the second call's result and reads it with `Read` while the command is still waiting for the release signal. Once the release signal is sent, the command goes on producing output.

## Then

- The first call succeeds and hands back the command output. Even though the output looks like a move to the background, `tool.ended` carries no background declaration, and the background-process table has no corresponding registration (DV-18).
- The second call succeeds. The model gets the output produced so far, the reason for moving to the background, the process id and the on-disk path of the complete log, and the body carries no operating instructions. One commit shows both the `tool.ended` declaration and the registration of the same process, with call, device, workspace and description agreeing with the declaration, the description taking `intent` (BP-02).
- `Read` reads up to the then-current end by the handed-back path while the command is running; that file afterwards receives the output the same process goes on producing (DV-18).

## Related coverage and design boundaries

- [Device budget and process group](bash-foreground-budget-device.md) covers separately that the same process is kept after the budget expires, and that child processes in the same group exit together on stop.
- [Idempotent closing](process-outcome-idempotent.md) covers the outcome entering the starting agent's inbox after a natural exit and deleting the original registration, and repeated closing (BP-08). Per BP-08, BP-09 and BP-11, the device has no outcome callback entry, and the waiter starts after the registration and `tool.ended` commit.
- The [background-process spec](../specs/04-device/processes.md) provides that there is no separate start-background tool, and that the default description is taken from the beginning of the command. `ShellTaskList` reads the registration; `ShellTaskKill` determines the device by the registration and stops, and `Read` reads the log by the on-disk path (BP-01, BP-02, BP-05, BP-12).

## Glossary

- **Foreground wait budget**: `Bash`'s `timeout_ms`. When still running at the deadline, the same process moves to the background.
