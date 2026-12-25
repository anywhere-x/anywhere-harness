---
id: archive-session
title: Archive a session, then unarchive it
proves: [AR-01, AR-02, AR-03, AR-04, AR-08, AR-10, AR-12]
edge: [地基：归档时子代理还在跑, 地基：取消归档时归档块已被清理]
---

# Archive a session, then unarchive it

English | [中文](archive-session.zh.md)

## Given

Session `s-1`: main agent `m` and subagent `c-1`, both idle; no cross-agent delivery pending effect, no background-process rows, and all external notifications delivered.

## When

1. The product requests archiving, without a cleanup retention, using the deployment default of 7 days.
2. The engine checks the preconditions: all satisfied → in one transaction it appends `session.archived` for each agent, packs the journal and inbox rows into archive blocks, and deletes the journal, inbox and view rows from the hot tables.
3. During archiving the product sends another message: the inbox rejects the write.
4. The product requests unarchiving: the rows in the blocks are put back as-is (sequence numbers and arrival order unchanged) → each agent's `session.restored` is appended → the four views are recomputed from row 1 → the archive blocks are deleted.
5. Afterwards it is archived once more, with the retention recomputed from this archiving moment.

## Then

- Archiving deletes no data: the journal row count in the blocks = the hot tables' original row count + one archive marker for that principal (AR-02).
- During archiving every write is rejected (AR-03).
- After unarchiving the row sequence numbers are exactly as before archiving, and the views match the pre-archive state (AR-08).
- When the cleanup retention is due, the block content is emptied; unarchiving at that point is rejected as "session does not exist" (AR-04, AR-10).
- With an agent running, a delivery in flight or background-process rows, archiving is rejected, returning the activity state, the pending-answer count and the queued-input count (AR-01, AR-12).
