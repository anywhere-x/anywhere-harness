---
id: observation-queue-recovery
title: After a bounded observation queue loses a hint, the periodic check catches up without skipping the position
proves: [SV-03, BP-11]
edge: [服务接口：两个节点先后提交同一个代理，推送乱序到达, 服务接口：提交后、推送前提交方节点崩溃]
---

English | [中文](observation-queue-recovery.zh.md)

## Given

A connection is open on the agent's event stream and has written its first `live_snapshot`; its position is the end of the event pipe at that moment, and its safe version number is the agent's current revision. The product's commits are synchronously committed facts; a commit's observation hint only speeds up catch-up and is not an execution fact. The connection keeps two monotonic deadlines of its own, the heartbeat and the watermark check, independent of what the pipe delivers.

## When

1. A commit's observation hint is lost, and the watermark check and the heartbeat both fall due.
2. The watermark check falls due again. Then another commit is made and the connection is nudged without its revision, and after that a hint for the already-covered old revision arrives.
3. Under continuous live output another commit's hint is lost: a live frame is read as the check falls due, and the check falls due again while a live frame is queued and more follow.

## Then

- The first check delivers nothing: it writes only `: ping`, marks the connection as behind once and keeps the safe version number at the old value (SV-03).
- The second check delivers the lost commit as an `update` whose `id` is the cursor of that commit's revision; the connection's position is exactly what it was before, not skipped ahead, and the behind-once mark is cleared. The nudge without a revision delivers the next commit as an `update` at the same position. The hint for the already-covered old revision is consumed with only a `: ping`, and the safe version number stays at the newer commit's (SV-03).
- Under continuous live output the `live` frames carry no cursor, and each frame read pushes the heartbeat deadline by a whole heartbeat interval. The first check finds the connection behind once with the safe version number unchanged; the second delivers the lost commit as an `update` whose `snapshot.queued_inputs[0].request_id` names it, before the live frame queued behind it, and the connection keeps the position it had before the check. The safe version number is then the lost commit's, the live frames queued behind the `update` are read in order, and delivering previews leaves the watermark deadline untouched, so the database polling stays independent of the live traffic (SV-03).

## Glossary

- **Safe version number**: the version covered by the complete snapshots and timeline increments this connection has already written out successfully.
- **Observation hint**: metadata that only speeds up the client's catch-up, not an execution fact; when one is lost, the watermark check still finds the commit in the database.
- **Behind once**: the mark a watermark check leaves when it finds the database ahead of the safe version number; only a check that finds it so again delivers the catch-up.
