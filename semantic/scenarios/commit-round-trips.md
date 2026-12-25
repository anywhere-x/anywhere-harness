---
id: commit-round-trips
title: One workflow session's commit round trips stay within the interface-call budget
proves: [C-01, C-05, L-03, L-04, SV-10]
---

English | [中文](commit-round-trips.zh.md)

## Given

A new session in an isolated database, with no observer subscribed. The configuration has the same shape as the stress-test `workflow` load: the parent agent has Write, DispatchSubagent and WaitMailbox, and the subagent definition has Read; two scripted model endpoints answer 6 times in total (the parent 4 times, the subagent 2 times), with no retries and no waiting on real time. The Store interface is wrapped in a counting layer that records the number of interface calls of each kind as a persistent fact; the count is classified by interface call and does not depend on statement sampling.

## When

1. The product creates the session and commits the first message; the parent agent is woken and claims the execution.
2. In its first step the parent agent uses Write to write a draft file in the workspace; in its second step it calls DispatchSubagent to dispatch a subagent; in its third step it calls WaitMailbox and suspends waiting for the inbox.
3. The subagent is woken by the delivery; in its first step it uses Read to read the draft file back, and in its second step it hands back the review result and ends.
4. The result is delivered into the parent agent's inbox, the wait is released; in its fourth step the parent agent reads the result, gives the final answer and ends.
5. Immediately after each successful commit, and before the model dispatch and the tool dispatch are initiated, it is confirmed: the execution-right sample in the commit receipt is consulted first; for a dispatch more than 1 second past the sample's starting point (such as after a retry or a long callback), the database is read again to confirm. After the subagent commits, its public publication first asks the subscription with the parent agent revision from the receipt. Device authorisation still reads the database; the product authorisation snapshot is not wired in.
6. After the session has completely wound down, the counters are read and this session's interface-call counts are checked against the budget table, kind by kind.

## Then

- The session completes with 6 model calls: the parent writes the file, dispatches, waits and winds down, the subagent reads the file and hands back the result; both endings end with `model_completed`.
- No kind of Store interface call exceeds this fixture's interface-call cap (tightened relative to the "now" baseline on the interface-call measure): connection checkout at most 70; write transactions at most 28; read-only transactions on the advancing path at most 11; delivery-pump patrol reads at most 24 separately; single reads of the lease remainder at most 3; single reads of the step-boundary revision at most 6; device-authorisation single reads at most 3.
- The confirmations immediately before a model dispatch or a tool dispatch use the execution-right sample in the commit receipt and no longer read the database separately: for the kinds a receipt can cover, the single read of the lease remainder goes to zero, while the independent kinds (renewal checks, hint checks, suspension observation and the like) remain.
- Reading back once the sample is past its 1-second freshness period: when the monotonic time from the commit request being sent to the dispatch being initiated exceeds 1 second, the database is read again to confirm before dispatching (L-03); a receipt from a re-commit hitting "already committed" carries no execution-right sample, and the database read is used as before (C-02).
- The assertions use only persistent facts: the interface-call counts themselves and the journal rows in the database; they do not depend on real time and use no sleep to wait for a condition to hold.
- With no subscriber, the public publication after the subagent's commit first asks the subscription with the parent agent revision from the receipt; on a miss it publishes nothing and does not read the parent agent revision again (SV-10). Device authorisation still reads the database: the product authorisation snapshot is not implemented, the receipt field is reserved and is currently empty on all three databases. Read-only transactions on the advancing path and delivery-pump patrol reads are counted separately.
