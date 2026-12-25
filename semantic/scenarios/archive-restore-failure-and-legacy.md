---
id: archive-restore-failure-and-legacy
title: A failed restore rolls back as a whole, and existing plaintext archives can be restored
proves: [AR-10, AR-14]
edge: [地基：明文 JSON 的存量归档块被取消归档, 地基：压缩或解压中途失败（内容损坏）, 地基：取消归档时归档块已被清理]
---

English | [中文](archive-restore-failure-and-legacy.zh.md)

## Given

The test contains an old plaintext archive with unread input, a session with several archive blocks, and a session still running.

## When

1. The old plaintext archive is restored.
2. The later archive block of the multi-block session is corrupted and a restore is attempted; the corruption is then repaired and retried.
3. Archiving a running session is explicitly authorised to wind down first, and a failure is triggered while writing the archive block.
4. A third session is archived again, the archive retention is awaited and the cleanup completes, then an unarchive is attempted.

## Then

- The plaintext archive keeps the original arrival order, the known fields and the request receipts that can be confirmed.
- After a restore transaction fails, the archive blocks are kept intact, and the hot tables have no partially restored rows. After the archive block is repaired, the whole session can be restored.
- After writing an archive block fails, the committed journal and the original execution right are still kept.
- An unarchive request after the archive block is cleaned up returns session not found.

## Glossary

- **Hot tables** are the journal, inbox and views used during normal running.
