---
id: rust-windows-sandbox-process-tree
title: The Windows restricted Job still terminates descendants after the parent process exits
proves: [DV-11, DV-19, DV-41]
---

English | [中文](rust-windows-sandbox-process-tree.zh.md)

## Given

On Windows start a command with a real restricted token allowing writes only to a temporary fixture subdirectory, the target being in the Job from creation. The parent process exits first after starting descendants, and the descendants keep running for the test period.

## When

1. The descendants try to write outside the scope, and write a marker within the scope proving they have started.
2. Confirm through the still-held handle that the parent process has exited, and the kernel reports the Job still has one active process.
3. Terminate and wait for the whole tree through that Job handle, checking the out-of-scope marker and the output stream.

## Then

- The descendants inherit the original write restriction; only the in-scope marker is created.
- The parent process's exit loses no ownership of the descendants; after the stop the Job is confirmed to have no active process, and the output stream ends.
