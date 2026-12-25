---
id: observation-queue-recovery
title: After a bounded observation queue loses a hint it catches up completely, and stops new work on close
proves: [SV-03, BP-11]
---

English | [中文](observation-queue-recovery.zh.md)

## Given

Execution facts are already synchronously committed. The observation queue holds the session, the agent, the
version range of commit receipts and the document kind. The client observes the same agent through the event
pipe, and the node also manages process waiters and background advancing threads.

## When

1. One commit's observation hint is lost, and the next commit's document batch arrives but leaves a gap in the
   middle of the covered range. Handle it in ordinary reading and in reconnected catch-up reading respectively.
2. The snapshot read from the store for catch-up already contains a live event that is queued later. Keep
   consuming pipe events. On another catch-up the database read fails.
3. Switch the thread between committing metadata and closing, and between fast publishing and waiting for idle.
   The advancing thread commits one last observation hint before it ends.
4. Close the manager while the process waiter is reading the registration rows, then try watch and rebuild.

## Then

- The gap is filled from the safe version number the connection last wrote out successfully, with all timeline
  increments and document snapshots made up after authorisation. Only after a successful write is the version
  covered by that frame acknowledged.
- After catch-up, reading continues from the triggering record's position, filtering out old live events already
  in the snapshot. When the store read fails temporarily, send `reconnect_required/stream_unavailable` and then
  close, keeping the original watermark.
- The publisher's queued and in-flight counts are maintained by the same state owner; after closing there is no
  new queued work, and a fast completion does not permanently block the idle wait; join waits for advancing first
  and then for the last observation.
- After the process waiter is closed, no registration can be made and no new thread started, and rebuild reads
  the store no more; the existing registration facts stay complete for recovery to use.

## Glossary

- **Safe version number**: the version covered by the complete snapshots and timeline increments this connection
  has already written out successfully.
- **Observation hint**: metadata that only speeds up the client's catch-up, not an execution fact.
