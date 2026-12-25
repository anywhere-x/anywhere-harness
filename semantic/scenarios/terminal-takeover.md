---
id: terminal-takeover
title: The final state and credential are checked before actually advancing on recovery, and an old snapshot cannot resurrect a run
proves: [S-07, T-10, T-13, L-09]
edge: [地基：恢复快照读到运行中，真正推进前该执行已结束或凭证已换主]
---

English | [中文](terminal-takeover.zh.md)

## Given

The recovery scan has already read a running-run snapshot, and the takeover work is queued but has not actually advanced yet. The takeover may come from an explicit single-machine startup recovery or ordinary cluster contention.

## When

1. Establish a controllable hand-off point between the recovery reading the snapshot and the worker thread actually starting; let the original run commit a failed final state first, then release the takeover work.
2. Another path, at the same hand-off point, lets the credential be replaced by another node, or lets the agent have already entered a new run, then releases the old takeover work.
3. Let the old takeover work try to continue, recording whether it calls the model, dispatches tools, fills in old-run journal rows or cleans up the lease.
4. As a control, a run that is really not yet ended and whose credential is still valid is continued by the taking-over node from the last persistent commit point.

## Then

- The persistent run state is re-read and the current credential checked before the work actually starts; a failed final state is not continued merely because the recovery snapshot still shows running.
- An ended run calls the model no more, dispatches no tool, starts no new step, fills in no row, and has no second final state.
- When the credential is invalid or the current run has been replaced, the old work stops, deletes no new node's lease and modifies no new run's views.
- A really unended run is taken over and continued normally, keeping the original run id and writing the start row no second time; in the end there is only one ending.

## Glossary

- Recovery snapshot: the persistent state read at scanning or claiming; it MUST still be re-checked before actually advancing.
