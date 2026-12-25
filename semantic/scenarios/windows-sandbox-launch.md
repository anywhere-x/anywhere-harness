---
id: windows-sandbox-launch
title: The Windows Rust Device validates authorised paths and starts a restricted PowerShell
proves: [DV-09, DV-11, DV-13, DV-41]
edge: [执行设备环境：Windows 准备失败或授权根无法验证]
---

English | [中文](windows-sandbox-launch.zh.md)

## Given

On Windows NTFS run the delivered Rust Device executable. The device has already chosen PowerShell. The test sends restricted commands through the reverse device channel and verifies an empty write authorisation on the native Job launcher.

## When

1. Request a restricted command while the sandbox capability is not yet verified. After the explicit probe, write files to two directories containing Chinese text, spaces or single quotes.
2. Narrow the next command's write roots. Verify an empty write authorisation, write exclusion, read exclusion, and explicitly approved unsandboxed execution respectively.
3. Put one lawful write root and one abnormal write root into the same request. The abnormal paths are respectively a directory junction, a directory with a junction ancestor, a path containing a junction and an upward hop, a path with a wildcard, a volume root and a share root.
4. Read the native launcher's licence notice from the delivered Device executable.

## Then

- While the sandbox capability is not yet verified, the restricted command returns `DEVICE_UNSUPPORTED`. After verification passes, PowerShell writes the files by the request's paths and text.
- After narrowing only the current write root is authorised. An empty write authorisation keeps normal reading and refuses creating files. A restricted request carrying a write exclusion is refused before start. Windows commands execute by the system account's read permissions. An explicitly host-allowed unsandboxed request uses the ordinary start path.
- An abnormal authorisation root returns `not_executed` at the preparation stage. The lawful candidate root and the junction target keep their original ACL. The lawful candidate root can be used for the next normal command.
- The delivered Device executable provides the native Windows launcher's licence notice, its content agreeing with the licence registered with the source.

## Glossary

- The Windows native launcher manages command processes inside the Device process with a restricted token, ACLs and a Job.
