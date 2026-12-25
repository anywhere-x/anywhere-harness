---
id: purged-session-rejects-reuse
title: A purged session id is never reused - message, re-create and fork are all rejected
proves: [AR-03, AR-05]
edge: [地基：已清除的会话编号又收到消息或新建请求]
---

# A purged session id is never reused - message, re-create and fork are all rejected

English | [中文](purged-session-rejects-reuse.zh.md)

## Given

Reproduced with a real engine process and a scripted model service. Session `s-ar` has been archived and its cleanup retention has passed: the archive block has been emptied into a purge marker (the content is gone, and this row is kept forever).

## When

1. The due cleanup has run: the archive block holds only the purge marker, and `archive_expired` no longer treats it as a due block (emptying is the end; there is no second cleanup).
2. This session id receives a user message again: the inbox rejects the write (AR-03).
3. A new session is created with the same session id (the commit port writing `session.created`): the commit port rejects the write (AR-03).
4. A fork from another session lands on this id as target: the fork is rejected (AR-03).
5. After the three rejections the database is examined: this session has no journal rows and no inbox rows — what the purge marker blocks is the write, not "write first and then delete".

## Then

- The purge marker keeps a purged session id rejected for writes by AR-03, and a newly created session cannot use it either (AR-05) — id non-reuse does not rely on convention but on that one marker row in the table.
- The rejection happens before the write: no new row is left in the database (AR-03).
