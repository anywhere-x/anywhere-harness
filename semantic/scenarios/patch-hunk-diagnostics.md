---
id: patch-hunk-diagnostics
title: Telling a whole-batch format error apart from a single-section locate failure
proves: [TL-16]
---

English | [中文](patch-hunk-diagnostics.zh.md)

## Given

The model uses `apply_patch`; one request has several file sections, and a file section has several modification blocks.

## When

1. First add a file, then modify another file, where the second modification block quotes only a passage of a long line. Check the failure result the model receives in the next round and the files on the device.
2. Submit patches that, respectively, cannot find the locator line, lack the block body, carry an illegal fragment marker, and search backwards out of order. Place an add operation after the first file section whose execution fails.

## Then

- A format error points out the input line number and reason, and nothing in the whole batch is written. The error MUST NOT echo the original text or the patch body.
- A locate error points out the input path, the file section and the modification block position. It matches only whole lines, and does not use a fragment for writing.
- On an execution failure the files and receipts already successfully written are kept, the failed file section is not written, later file sections are skipped, and partial success is not described as nothing modified at all.

## Glossary

- Modification block: one group of context, deleted lines and added lines within one Update; the first block may omit `@@`.
