---
id: windows-device-shell
title: Selecting the actually usable Shell on Windows and declaring the syntax to the model
proves: [DV-21, CF-19]
---

English | [中文](windows-device-shell.zh.md)

## Given

The Windows runtime device uses PowerShell. The shell-selection fixture provides PowerShell 7's standard install
location, PATH candidates and the system PowerShell 5.1. On a real Windows machine start the Rust Device and send
the workspace reminder to the model through the embedded Engine.

## When

1. Provide usable, failing and non-runnable PowerShell candidates respectively, and check the probe order and the
   failure result. Verify the system PowerShell 5.1 on a real Windows machine.
2. Pass a working directory containing special characters through an independent cwd. Execute a command with the
   selected PowerShell and send and receive input in an interactive terminal. Both restricted and ordinary
   commands pass Chinese text to the external process, then read its output. The caller passes `MSYSTEM` in the
   command environment.
3. Check the device capabilities against the system information. Obtain the interpreter path and syntax through
   the product liveness probe, then check the workspace reminder the model receives on its first round.

## Then

- Shell selection chooses an absolute path by the probe result. When all candidates fail, an unavailable result is
  returned. The system PowerShell 5.1 is usable.
- The command executes under the independent cwd, and the interpreter is fixed for the running device's lifecycle.
  A directly passed `MSYSTEM` does not change the interpreter. A pipe round trip containing Chinese keeps the
  original text.
- The capabilities, the system information and the liveness report give the interpreter's actual path and syntax.
  The model receives the system, Shell path and syntax of the Device corresponding to the current workspace.

## Glossary

- A usable Shell is probed by the device through an actual launch.
- `shell_syntax` is the command-syntax description declared by the device producer.
