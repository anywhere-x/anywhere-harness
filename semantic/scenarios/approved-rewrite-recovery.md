---
id: approved-rewrite-recovery
title: Approval recovery uses the persisted approved action, and lets one dispatch through within the receipt's freshness period
proves: [HK-04, D-06, T-23, M-03, O-01, L-04, L-09]
---

# Approval recovery uses the persisted approved action, and lets one dispatch through within the receipt's freshness period

English | [中文](approved-rewrite-recovery.zh.md)

## Given

The tool arguments in the model request are the original values; a pre-tool hook rewrites them to safe values, and the approval snapshot records the rewritten tool name, arguments and execution-subject facts. After a human or AI approval passes, the original node disconnects, and a new storage connection and tool socket recover from the original model journal.

## When

1. Resume the call on a new node after the approval passes; observe preparation, the dispatch delivery and the actual execution.
2. Resume the same completed call again; another attempt lacks the complete approval-action snapshot.
3. Reclaim the execution right after the dispatch commit has landed but before the device has sent it.
4. Reclaim the execution right when the sample has passed its freshness period (or there is no receipt sample).
5. Stop during the slow re-check of approval recovery.
6. Directly attempt the atomic commit of dispatch and delivery with the old credential, and compare it with a repeated commit under the current credential.

## Then

- The new node reads the tool name and arguments of the approved approval snapshot by the stable call id, and does not ask the hooks again; preparation, actual execution, delivery and timeline consistently use the safe values (HK-04, D-06, O-01).
- A completed call directly reuses the persisted result, and neither executes again nor adds an ending; when the approval-action snapshot is missing it fails closed and does not execute the original model arguments (M-03, T-23).
- A receipt within the 1-second freshness period lets this one dispatch through, and reads the lease no more; loss of the right is refused by the next commit; it writes no result row and releases no new holder's lease (L-04, L-09).
- Reading the database before dispatch finds the right lost: it executes no tool, produces no effect, writes no result row, and releases no new holder's lease (L-04, L-09).
- A frozen call does not start: there is no tool.dispatched, and it ends with tool.ended(not_started) and run.ended (D-06, T-23).
- The current holder's dispatch row and the delivery are committed in the same transaction, and a repeated commit is idempotent by the same source identity (O-01).

## Glossary

- **Approval-action fact**: the persisted `approval.started.action`, declaring the tool name awaiting approval, the complete arguments and the execution-subject facts of this call.
