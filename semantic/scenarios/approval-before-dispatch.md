---
id: approval-before-dispatch
title: Approval freezes the complete action, and the first dispatch after approval keeps the same tool card
proves: [T-11, T-12, T-20, T-22, T-23, A-02, D-06, M-03, S-01, S-05, V-03, V-13, SV-12]
---


# Approval freezes the complete action, and the first dispatch after approval keeps the same tool card

English | [中文](approval-before-dispatch.zh.md)

## Given

The model proposes a tool call that needs approval. The complete pre-approval parameters and the device facts are already settled, and the tool card is already visible.

## When

1. Start a human or AI approval, and look at the pending-approval card and the call journal.
2. After approval, disconnect the original node while nothing has been dispatched yet, and recover through a new store connection.
3. For another approval, reject, time out or cancel respectively; for another approved but not yet dispatched call, stop.
4. Corrupt or remove the approval action, then try to recover; with another normally approved action, execute it and then recover repeatedly.
5. Look at the timeline and the current pending approval, then rebuild the views.

## Then

- During the approval there is no dispatch row and no tool execution; the tool card still exists, showing the effective parameters and the approval reason.
- An approved but not yet dispatched call is not recorded as result unknown; the new store connection dispatches once, first time, from the device directory facts in the same approved snapshot, without asking the hook or the approval again; the dispatch row does not copy `device_directories`, and the approval action keeps the original snapshot.
- Reject, timeout and cancel all dispatch nothing and return a rejected result; a stop of an approved but undispatched call returns not started, and every proposal still has a unique result.
- A missing, corrupted or identity-mismatched approved snapshot fails explicitly and does not execute the original parameters; a finished call reuses the result and is not dispatched again.
- The public card and the pending approval carry no internal path or device-permission facts; after rebuilding, the card identity, parameters, result and visible approval information are consistent.

## Glossary

- **Approval snapshot**: the complete action awaiting approval, and the facts of the object it executes on, saved when the approval starts.
