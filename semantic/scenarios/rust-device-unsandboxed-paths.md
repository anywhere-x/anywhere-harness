---
id: rust-device-unsandboxed-paths
title: The Rust Device's unsandboxed working directory and logs use the system-account permissions
proves: [DV-12, DV-28]
edge: [执行设备环境：Rust Device 无沙箱命令使用宿主为沙箱登记的目录]
---

English | [中文](rust-device-unsandboxed-paths.zh.md)

## Given

The same system account starts a Rust HTTPS Device and a standalone reverse IPC Device, both allowing unsandboxed execution. The account can write one directory that the HTTPS Device registers as protected. The reverse IPC Device's restricted request separately declares a writable directory.

## When

1. Through HTTPS and through the standalone reverse IPC, use that directory as the working directory of an unsandboxed command.
2. Through HTTPS, use that directory as the data root of an unsandboxed background command, and query the files in that directory.
3. Through HTTPS request a restricted command to start in that directory. Through reverse IPC request a restricted command to start in another writable directory, trying to write to the protected directory.

## Then

- Both Devices' unsandboxed commands can write to the working directory by the system account's actual permissions.
- The HTTPS Device registers the background command normally and writes the process log under that data root. The file primitives can also query files by the account's permissions.
- The HTTPS Device refuses the restricted request before start. The reverse IPC Device, when a sandbox is available, allows writing only to the writable directory the request declares. When no sandbox is available it refuses before start. The restricted requests wrote to the protected directory in neither case.

## Glossary

| Term | Definition |
| --- | --- |
| Reverse IPC | The reverse WS host issues calls to the standalone Device child process through a private pipe. |
| Protected directory | The directory the HTTPS Device explicitly registers for restricted commands. |
