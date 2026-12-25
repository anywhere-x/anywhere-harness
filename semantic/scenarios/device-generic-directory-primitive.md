---
id: device-generic-directory-primitive
title: The device directory-transfer primitive knows no business: any relative path lands, and the execution directory has only its safety facts checked
proves: [DV-14, DV-48]
edge: [执行设备环境：多节点或多进程并发落地同名资产, 执行设备环境：资产落地时写文件失败或进程中断, 执行设备环境：资产包截断或条目路径冲突]
---

English | [中文](device-generic-directory-primitive.zh.md)

## Given

A real Rust device accepts asset pack and landing requests through local private IPC, using an isolated temporary data root.
The device implements only generic directory archiving (directory-v1): keeping empty directories, file bytes and the execute bit, and rejecting symbolic links.

## When

1. Land a lawful directory package using a relative path containing no asset prefix at all (such as `plain/dir/v1`); then land another package using `assets/skills/example/v1`. Check both receipts and the directory contents.
2. Submit a pack or landing request carrying a format field, an empty name, an out-of-bounds name, and a name containing `..`.
3. Under the data root's `assets/`, prepare a package directory for a STDIO start: make it correctly owned and 0o700, group-writable, owned by another account, and a symbolic link in turn, attempting `mcp.open` once each time.
4. Attempt a start using a private directory with a different number of segments but likewise under `assets/` (such as `assets/x/y`) as the package cwd.

## Then

- Both landings succeed: the device validates neither prefix semantics nor the number of segments, and the receipt hands back the complete path and the package bytes' SHA-256; the directory content agrees with the submitted package, and empty directories and the execute bit are kept.
- A format field, an empty or an out-of-bounds name are rejected as INVALID_ARGUMENT, publishing no copy.
- A correctly owned private directory starts successfully; group-writable, another account's ownership and a symbolic link are all refused a start.
- A private directory with a different number of segments likewise passes the safety check: the device neither assembles nor infers the `mcp/<name>/<version>` layout; the layout is declared by the caller.

## Glossary

- **Generic directory transfer**: the device recognises only one archive format and relative paths under the data root; asset type, version and manifest belong to the caller (DV-14).
- **Execution-directory safety facts**: owner, permission bits, not a symbolic link, located under the data root's assets/ (DV-48).
