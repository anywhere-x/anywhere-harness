---
id: live-stale-producer-after-takeover
title: After the takeover cleanup, a late live write from the old producer is refused
proves: [N-13, L-09, S-07, SV-13]
---

# After the takeover cleanup, a late live write from the old producer is refused

English | [中文](live-stale-producer-after-takeover.zh.md)

## Given

A run has produced live progress. The old producer has a write that has not yet reached the storage component; the takeover continues the same run and step, possibly using the same entry identity.

## When

1. The old write has already entered the call chain; control the timing of its arrival at the storage.
2. Cancel the old writer, clear the old progress, and let the new producer write the current content.
3. Let the old write through so that it arrives after the new content; run the same interleaving on memory and on Redis separately.

## Then

- A write from an invalidated producer MUST NOT overwrite the current content after the takeover, and refusing it MUST NOT rely only on the old node's local cancellation.
- The write right is decided by an explicit producer identity and an atomic check, not guessed from the body, the running duration, a missing field or a version decrease.
- The current run keeps producing output, and the fault signal does not block the normal recovery of persistent facts; the two components follow the same behaviour contract.

## Glossary

- Write barrier: the mechanism by which the storage atomically refuses an invalidated producer when it receives a write.
- Late write: an operation that has entered the call chain but reaches the storage only after the new producer has started.
