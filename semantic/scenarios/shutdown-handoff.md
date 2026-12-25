---
id: shutdown-handoff
title: A node shutdown hands off unfinished runs without producing a business failure or a user stop
proves: [L-05, R-12, S-07]
edge: [地基：节点关闭时模型仍在调用或推进尚未退出]
---

English | [中文](shutdown-handoff.zh.md)

## Given

The node is advancing runs that have not ended and a model call is still in progress; there is also recovery work possibly waiting to be dispatched. There is no stop request from a user or the main agent.

## When

1. Request the node's shutdown, establish a controllable hand-off point between cancelling the model and the advancing thread exiting, and observe the admission of new work and the old execution right during the shutdown.
2. Release the model cancellation and the advancer's exit, then let a successor node obtain the execution right and resume the original runs.
3. Another path leaves the old advancer unable to exit within the shutdown wait deadline, returning only afterwards; observe the wait-timeout report and the late cleanup.
4. Also cover the credential having already changed hands before the shutdown cleanup, and an unexpected cancellation that happens with no node shutdown and the execution right still valid.

## Then

- The shutdown state is declared explicitly by the node; new recovery work is no longer dispatched, and the old advancer cancels the model and dispatches no new tool. The shutdown writes no failed or interrupted run final state and produces no failure or stop reminder.
- Only after confirming that the old advancer has stopped and its drafts will not be committed again is the unfinished execution right released under the original credential; when the exit is not confirmed, the shutdown returning is not treated as the thread having exited, the mutual-exclusion protection is not lifted early, and the wait is reported explicitly as incomplete.
- The successor node continues the same run from the original persistent commit point without requiring the user to resend; in the end only one real final state is produced.
- A late shutdown cleanup can neither delete the new node's credential nor write a final state onto a run that has already changed hands or ended.
- An unexpected cancellation that is not a node shutdown, with the execution right still valid and no stop initiator, still ends as failed and keeps the existing failure reminder; a real failure MUST NOT be swallowed into a shutdown hand-off.

## Glossary

- Shutdown hand-off: when a node exits, the runs that have not ended are left for a successor holder to continue.
