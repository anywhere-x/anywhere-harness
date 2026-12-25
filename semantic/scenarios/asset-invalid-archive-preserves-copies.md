---
id: asset-invalid-archive-preserves-copies
title: An illegal asset package publishes no copy; existing copies and later publications remain usable
proves: [DV-14]
edge: [执行设备环境：资产包截断或条目路径冲突]
---

English | [中文](asset-invalid-archive-preserves-copies.zh.md)

## Given

A real Rust device accepts asset landing requests through local private IPC. The device has already published one skill copy in a temporary data root, the copy having a body, attached files and a manifest.

## When

1. For the same skill, submit in turn a truncated package, a package with an out-of-bounds entry, a package with duplicate entries, and a package whose file and directory conflict with each other. After each rejection check the publishing directory and the original copy.
2. Submit a lawful package for a new version path of the same skill, with both the body and the attached files changed. Read the original copy and the new copy the device returns.

## Then

- Each illegal request is rejected with `INVALID_ARGUMENT`, certainty not executed. The publishing directory still contains only the original copy, and the body, attached-file and manifest bytes of the original copy are unchanged.
- The lawful package produces a complete copy at the new version path; the new directory contains the corresponding new body, attached files and manifest, and the original copy is kept complete.

## Glossary

- **Copy**: the complete directory the device returns after one asset landing succeeds.
