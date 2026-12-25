---
id: sandbox-background-child-inherits-scope
title: A background child Shell inherits the command's sandbox path constraints
proves: [DV-11]
edge: [执行设备环境：命令里 `sh -c "… &"` 再起子进程]
---

English | [中文](sandbox-background-child-inherits-scope.zh.md)

## Given

A real Rust device uses Seatbelt on macOS. The command's writable scope is only the test data root. The data root holds a readable file and an explicitly read-denied test file respectively.

## When

1. Start a background child Shell inside the sandbox, and wait for the child Shell to finish.
2. The background child Shell reads the ordinary file and writes a completion marker in the data root. It then tries to read the denied path and write to an ordinary test path outside the data root.

## Then

- The background child Shell can do the authorised reads and writes. The parent Shell receives the child Shell's successful exit status, and the marker content in the data root is readable.
- For the explicitly denied read and the write outside the data root, the operating system refuses both. The denied file's bytes keep their original value, and no new test file appears outside the data root.

## Glossary

- **Background child Shell**: another Shell process started with `&` in the parent command and waited for by that parent command.
