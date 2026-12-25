---
id: sandbox-file-primitive-boundary
title: File primitives are independent of the command sandbox, and file tools enforce their own path policy
proves: [DV-11]
edge: [执行设备环境：文件原语的边界]
---

English | [中文](sandbox-file-primitive-boundary.zh.md)

## Given

The local Rust device has verified Seatbelt. Beside the command's working directory there is another test directory. The engine file tool's path decision is verified with an independent fixture.

## When

1. A command carrying a sandbox policy reads the adjacent file. Another command explicitly denies reading that file and has only the working directory as its write-allow scope, trying to read and write the adjacent file and to create a directory in the adjacent directory.
2. Issue file-primitive requests against the adjacent directory, listing, creating a directory, moving and deleting a file in turn.
3. Use the engine file tool to read and list an authorised path. Add an explicit read denial for the same path, then repeat the call.

## Then

- The command executes per each call's sandbox policy. When not explicitly denied the adjacent file is readable; afterwards the explicitly denied read and the out-of-scope write both fail.
- The same device's file primitives execute per their own requests, and listing, creating, moving and deleting all succeed. The engine file tool enforces its own authorisation decision as usual, and after an explicit read denial is added it refuses the corresponding Read and List calls.

## Glossary

- **File primitive**: a file operation the device provides. The engine's file tool calls it after deciding the business path authorisation.
