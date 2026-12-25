---
id: sandbox-literal-data-root
title: Seatbelt treats a data root containing quotes and backslashes as a literal path
proves: [DV-13]
edge: [执行设备环境：路径里带引号或反斜杠的数据根]
---

English | [中文](sandbox-literal-data-root.zh.md)

## Given

The local Rust device has verified Seatbelt. The test directory's name contains quotes and backslashes.

## When

1. Start a command carrying a sandbox policy with that directory as the data root and writable root. The original command reads an ordinary file and starts a standalone child Shell trying to read an explicitly denied file and write a file outside the root.
2. Also use a directory containing the same special characters as the explicit write-allow path and the command's working directory. The command writes a test file inside the directory and tries to overwrite a file explicitly denied writing.

## Then

- The sandbox policy takes effect by the literal path. The allowed reads and writes succeed, the file outside the root is not created, and the explicitly denied file is neither read nor rewritten.

## Glossary

- **Seatbelt**: the operating-system sandbox by which the device imposes path restrictions on commands on macOS.
