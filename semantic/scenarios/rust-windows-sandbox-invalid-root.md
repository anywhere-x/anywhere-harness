---
id: rust-windows-sandbox-invalid-root
title: Rust Windows verifies all authorisation roots before modifying directory ACLs
proves: [DV-13, DV-41]
edge: [执行设备环境：Windows 准备失败或授权根无法验证]
---

English | [中文](rust-windows-sandbox-invalid-root.zh.md)

## Given

On Windows NTFS create a write root and a directory junction pointing at another directory, recording both directories' original access lists.

## When

1. In turn, use the directory junction, a junction path containing an upward hop, and a volume root as the second write root, the same request's first write root staying valid.
2. Also apply for authorisation with a directory overlapping the installation or a protected path.

## Then

- Each preparation is explicitly refused, returning no restricted instance with a startable target. The access lists of the earlier valid write root and of the real junction target stay unchanged.
- When the installation or a protected path overlaps, capabilities MUST NOT be added.
