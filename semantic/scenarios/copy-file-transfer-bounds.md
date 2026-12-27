---
id: copy-file-transfer-bounds
title: CopyFile checks a bounded complete source file and then atomically publishes the target
proves: [DV-36]
edge: [执行设备环境：有界复制普通文件与空文件, 执行设备环境：有界读取未到末尾、长度或摘要不符, 执行设备环境：来源设备不支持 stat 摘要, 执行设备环境：来源文件超过 16 MiB]
---

English | [中文](copy-file-transfer-bounds.zh.md)

## Given

An agent calls CopyFile between two workspaces. The source device provides `stat` with SHA-256 and a range `read` that declares the total length and EOF. The target device supports one complete atomic `write`.

## When

1. Copy a small file and an empty file respectively, once from a Device bound over direct HTTP and once from a Device bound over reverse WS.
2. Copy a file larger than 16 MiB, then request a copy from a device that declares no `file.stat` digest.
3. Make the source give an early EOF during the read, not reach EOF, a total length or bytes different from what it declared, or hand back a different digest after the read.

## Then

- The small file, after being checked by real path, length, EOF and SHA-256, is sent to the target as one complete atomic write only. The empty file likewise MUST be checked for zero length, EOF and the empty-content digest (DV-36).
- A file inside the 16 MiB bound is copied the same way over either binding; the binding a Device uses MUST NOT lower the bound, so a file between 1 MiB and 16 MiB does not fail as a protocol violation (DV-36).
- Above 16 MiB it returns `RESOURCE_EXHAUSTED`, and when the digest capability is missing it returns `DEVICE_UNSUPPORTED`. In neither case is the body read or the target written (DV-36).
- Any incomplete length, EOF or digest evidence makes the copy fail, and the target keeps its original content (DV-36).
