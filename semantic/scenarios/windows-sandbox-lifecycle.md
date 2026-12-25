---
id: windows-sandbox-lifecycle
title: A Windows non-interactive command receives EOF in time; timeouts and explicit termination act on the held launcher
proves: [DV-07, DV-11, DV-18, DV-19, DV-41]
---

English | [中文](windows-sandbox-lifecycle.zh.md)

## Given

On a real Windows machine start a non-interactive restricted command through the Rust Device's reverse channel. The Device holds the Job handle managing the command and its descendants. The test uses the foreground execution, the move-to-background and the standalone background start entries respectively.

## When

1. A foreground command waits on standard input; another non-interactive command waits on standard input at the execution entry of a budget move to the background.
2. A command not allowed to move to the background reaches its execution deadline.
3. A command moves to the background after the foreground budget is reached; the caller explicitly terminates it and waits for the final result.
4. Background commands managed by this Runtime still exist when the Runtime shuts down; contrast with a command that has already exited.
5. Cancel the observation of a command's output, sending no termination instruction.

## Then

- A non-interactive command receives EOF at once, not waiting forever because the host left an input pipe unclosed.
- On a Windows foreground timeout, an explicit background termination and the Device closing managed resources, termination goes through the held Job and waits for the process exit.
- After an explicit termination the status is `stopped`, and later waits return a stable exit fact.
- Terminating an already-exited command again returns `already_ended`. On shutdown the Device reclaims the managed commands that moved to the background. After the output observation is cancelled, the command goes on running.
- The real Windows machine's process table confirms that the timeout and the managed reclaim make the target process exit. Job descendant reclamation is verified by the native process-tree scenario.

## Glossary

- Held process: the process object and operating-system handle the Runtime still holds, as distinct from merely saving a PID that may be reused.
- EOF: the input stream has ended, and the reading program can return at once, waiting no more for host input.
