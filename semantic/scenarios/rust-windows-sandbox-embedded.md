---
id: rust-windows-sandbox-embedded
title: The embedded Rust Engine actually enforces the Windows write restriction through Local
proves: [DV-09, DV-10, DV-13, DV-41]
---

English | [中文](rust-windows-sandbox-embedded.zh.md)

## Given

An ordinary Windows user starts the Rust Engine in an isolated NTFS directory, and the Engine starts the adjacent Rust Device process; capabilities are read and commands executed as the product. The host protects one subdirectory in the workspace.

## When

1. Probe capabilities passively, reading this Runtime's private temporary directory.
2. Apply for write access to the whole workspace; contrast with explicitly authorising the private temporary directory and two unprotected subdirectories.
3. Query capabilities again, then narrow to one subdirectory, configuring a read denial for another directory at the same time.

## Then

- Start and passive probing trigger no sandbox probe, and the capability report is none; the private temporary directory is not the shared system temporary directory.
- When the authorisation covers the host-denied subtree, the target command is not started; after authorising the unprotected subdirectories separately, the command executes under the real write restriction.
- The second probe echoes the complete Windows partial-write-restriction capability; after narrowing, the other directory can still be read but not written.
