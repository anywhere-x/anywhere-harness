---
id: persistent-tool-call-identity
title: A new answer avoids every persistent call identity, and resumption reuses the original call
proves: [T-14, T-23, M-03, RW-05]
---

# A new answer avoids every persistent call identity, and resumption reuses the original call

English | [中文](persistent-tool-call-identity.zh.md)

## Given

The main agent has already completed one tool call, and the model may later give the same call id again. The old call may be hidden by a rewind, replaced by compaction, or already copied into a forked session along with the journal.

## When

1. After rewinding to the beginning, the storage is closed and reopened and the model is made to give the same call id; in another path the old history is compacted first and the session forked, and then the model is made to give the old call id.
2. The new answer is advanced and the tool executed through the simplified model socket and through the provider model socket separately.
3. A recorded call awaiting approval is resumed and replayed, observing the identity and the number of external actions.

## Then

- The call of a new answer uses an id not occupied in this agent's persistent journal; the answer, dispatch and result use the same id, and the new action completes normally (T-14, T-23, M-03).
- A rewind dead zone still occupies the original identity, and compaction and fork copying likewise do not make an old identity available again (RW-05, T-14).
- Resuming a recorded call reuses the original identity, keeping only one dispatch and result, and the external action is not repeated by resumption replay (T-14, T-23).

## Glossary

- **Persistent call identity**: a tool call id already recorded in the original journal, regardless of whether the current model can see that stretch of history.
