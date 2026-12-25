---
id: rust-windows-sandbox-multiple-roots
title: Rust Windows actually probes and executes commands with this call's authorised write roots
proves: [DV-09, DV-10, DV-11, DV-41]
edge: [执行设备环境：Windows 设备, 执行设备环境：Windows 多个可写目录及后续收窄, 执行设备环境：Windows 配置写拒绝子目录]
---

English | [中文](rust-windows-sandbox-multiple-roots.zh.md)

## Given

Use a real Rust Device on Windows and an NTFS temporary fixture, start the reverse device channel, and fix on the PowerShell that passed device probing. Test directories A and B do not contain each other.

## When

1. First read capabilities passively, then explicitly request a probe and read capabilities again.
2. Request a restricted command carrying a write-denied subdirectory.
3. Explicitly authorise the device's private temporary directory and A and B, writing to the two roots with foreground commands respectively; on the next run keep only the private temporary directory and A, and a background command tries to read B and write A and B.

## Then

- Before probing it is none; after the real-machine probe passes it declares windows-acl-write, explicitly not supporting read and write exclusion, supporting several write roots, with a partial guarantee. Passive reading starts no probe and returns the verified facts.
- The write-denied subdirectory is not ignored, and the command returns DEVICE_UNSUPPORTED before start.
- The first time both A and B can be written; after narrowing A is writable and B readable but not writable, and the old authorisation is not carried into the next execution.
