---
id: archive-purge-current-identity
title: Due cleanup acts only on the currently due archive, and an old scan deletes no new data
proves: [AR-04, AR-05, AR-08, AR-10, AR-13, N-04]
edge: [地基：到期扫描后取消归档并重新归档, 地基：同一会话的部分归档块尚未到期, 地基：快速取消后再次归档（数据库时间相同）]
---

English | [中文](archive-purge-current-identity.zh.md)

## Given

One session has several archive blocks whose old retention period has expired; another connection may legitimately cancel the archive and archive again with a longer retention period.

## When

1. Pause the old scan, cancel and archive again on another connection, then let the old cleanup continue.
2. As a control, let cleanup hold the session lock first, then request cancelling; also test partial blocks that are not yet due and a second block whose condition fails.
3. When the database-recorded time is the same, archive and cancel several times in a row; retry after a failure during packing or restore.

## Then

- The old scan does not authorise deleting new blocks, and cleanup re-reads the current retention inside the lock; an old observed value cannot purge a replaced block, and unread content is kept complete.
- Only when the current whole session is really due is it emptied into a permanent marker; with a part not yet due or any condition failing, not a single block is emptied separately.
- After cleanup completes first, cancelling explicitly reports not found, and cannot resurrect expired content.
- The markers of a legitimate fast cycle and of a failure retry are told apart by the real journal sequence numbers, not by waiting time or millisecond precision.

## Glossary

- **Old scan**: a previously observed candidate; it is only a hint and cannot stand for the current block identity or due facts.
