---
id: run-terminal-boundary
title: A run's final state is unique, and the closing commit atomically seals off the old execution right
proves: [T-10, T-13, C-01, C-02, L-05]
edge: [地基：同一执行已结束后收到新提交或同批结束行后仍有执行内行, 地基：结束提交与旧推进者或新节点竞争]
---

English | [中文](run-terminal-boundary.zh.md)

## Given

The agent has one run that has not ended. The advancer holds a valid execution right, and the steps and tools before the end have already been wound down. There are also possibly late old commits, and new nodes that will compete to obtain the execution right.

## When

1. End the run with completed, failed and stopped respectively; observe the facts other writers can see before the closing transaction settles, then compete for the execution right after the transaction settles.
2. Resubmit an already-successful closing batch with the same source key and the same content; also write another end row for the same run with a different source key.
3. Submit a new step, model result, tool dispatch and tool result to the ended run respectively; also submit a batch of drafts that still contains in-run rows after the end row.
4. Manufacture a transaction failure in the closing commit, then read the journal, views, deliveries and execution right; retry the complete closing batch.
5. After a new node obtains a new credential, let the old advancer's late wind-down cleanup arrive, and continue handling a new message with a legitimate new run.

## Then

- The same run has only one end row, and it is that run's last in-run journal row; a second final state from a different source and in-run commits after the end are both rejected as a whole batch, with no partial write or external tool dispatch.
- An exactly identical committed batch returns "already committed", writing no extra final state, leaving the final state's content unchanged, and not reactivating the ended run.
- The end row, the idle view, the same-batch deliveries and the deletion of the old execution right commit together; other writers see no intermediate state where the final state is committed while the old execution right is still usable.
- On a transaction failure, journal, views, deliveries and lease roll back together; after the retry there is still only one final state.
- The old wind-down cannot delete the new node's credential, and a legitimate new run can advance under a new run id; the new run does not reuse the ended number.

## Glossary

- Final state: the unique ending fact of a run that has been persistently committed.
