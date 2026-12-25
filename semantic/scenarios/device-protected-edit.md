---
id: device-protected-edit
title: The device reads and writes by system permissions and publishes files atomically
proves: [DV-34]
edge: [执行设备环境：普通覆盖、仅新建和回执丢失]
---

English | [中文](device-protected-edit.zh.md)

## Given

Two real device instances are started under the same host and system account. The temporary directory contains an operation root, an adjacent directory and files restricted by system permissions. The caller holds valid device credentials, and the file samples contain arbitrary raw bytes.

## When

1. Through private IPC and through HTTP, read a file in the adjacent directory, using the absolute path, a relative upward path and a symbolic link respectively. Read a file the system account cannot access.
2. The two instance overwrite the same file ordinarily in sequence, then read all published bytes. Also, while the target name is idle, issue two explicit create-news concurrently, then repeat create-new on the already existing target.
3. Discard one receipt once the write has been delivered. Check the caller's device, request and Runtime identities, and the real file and the number of writes.
4. Request with a field for conditional writes that has already been retired; also request create-new with a test instance that has not published the exclusive capability.

## Then

- The working directory provides a baseline for relative paths only. Accessibility follows the actual system-account permissions, and a system refusal is returned as the real error.
- After an ordinary overwrite succeeds, the complete raw bytes of the last publish are readable. Of concurrent create-news exactly one succeeds; a collision returns `FILE_CONFLICT` and keeps the original content.
- A lost receipt is closed as `RESULT_UNKNOWN`, and the number of automatic deliveries of the call is one.
- An illegal field is explicitly refused. Create-new without a capability declaration is refused at commit, and the existing entry stays unchanged.
