---
id: runtime-deployment-isomorphism
title: Swapping the infrastructure keeps the execution rules and the takeover flow shared
proves: [N-07, N-08, N-13, L-11, S-07]
edge: [运行设施：本地与云端替换基础设施后执行同一场景]
---

# Swapping the infrastructure keeps the execution rules and the takeover flow shared

English | [中文](runtime-deployment-isomorphism.zh.md)

## Given

Locally SQLite and the in-process memory live component are used; in the cloud PostgreSQL or MySQL is paired with Redis. The three assemblies share the same set of behaviour acceptance, using the same requests, model responses and tool results. Cloud nodes share the storage and the necessary keys. In this story "single machine" refers specifically to an instance holding the local SQLite exclusive guard that covers the actual exit of every execution process, and explicitly authorising local_exclusive_reclaim at the startup boundary; for trusted embedded acceptance the host explicitly undertakes the equivalent exclusivity guarantee. A cluster declares `expired_only`. PostgreSQL admission and the protection of valid leases are in [PostgreSQL cluster admission and takeover](deployment-mode-guard.md). MySQL's two-process admission is in [MySQL cluster admission](mysql-cluster-admission.md).

The overall acceptance is carried out in layers: this scenario verifies the cross-component shared run story below; the fault contracts of the infrastructure are verified by the separate scenarios listed at the end. Only when the real behaviour tests of each corresponding layer have all passed can the overall deployment-isomorphism acceptance be considered passed. The tests bound to this scenario do not thereby claim to prove the other fault stories.

## When

1. The product resubmits the same body and a modified body under the original request id while the message is still pending. After the message is read in, the product queries the receipt by the original request id, then waits for the original run to end and explicitly submits an input with the same id. Another run advances to a tool call that needs approval, stays suspended until it is answered, and continues the original run after the answer and after a repeated answer; the model reads the tool result and ends.
2. In another round the user stops at the same approval suspension; neither a repeated stop nor a late approval answer can revive the stopped run.
3. A failure happens after a cross-agent delivery has written the target message but before its taking effect is confirmed; retry after the rollback. Then deliver the same identity again; the target receives and reads in only one copy of the message.
4. Advance to a group of tool calls in the third step: the first two steps are complete, one call has been dispatched but has not ended, and another has not been dispatched. The node holding the execution right crashes and is taken over; the unknown result is filled in and the undispatched call is executed; the taking-over node crashes again at the next model call, and is taken over again until the end.
5. At startup recovery prepare a complete old-lease snapshot larger than the single-batch cap of ordinary patrol, containing several old holders and a holder with the same node id as the new node. Locally all the old leases are reclaimed early within their validity, then the continuing work is dispatched; the new lease produced by the first continuer is not part of the old snapshot. In the cloud neither startup nor ordinary patrol takes a valid lease away, and the takeover is contested only after expiry. The two entries, once they have obtained the credential, enter the same takeover flow and recover the same interrupted run.

## Then

- All three assemblies keep only the first pending body. The receipt query after intake confirms the original input. Explicitly submitting an input with the same id after the original run has ended produces a new persistent input and triggers another run. No tool is dispatched before the approval, and after a repeated answer the tool executes only once. The original step's tool result is handed back to the model, and the original run starts and ends only once.
- A user stop writes a user-initiated interrupted outcome, cancels the approval and refuses the tools not yet dispatched; no tool actually executes, and a late answer does not revive it. The stop keeps the agent-local shutdown semantics.
- When the delivery fails, the target message and the taking-effect confirmation roll back together; the failure keeps the original delivery identity and schedules a retry; a successful retry and a repeated delivery leave only one copy of the target input, and do not store an exception body as the persistent error classification.
- The crash takeover continues the original run and the original step number, and writes no duplicate run start or logical-step start or end. A completed call is not reopened; a dispatched call with no result gets unknown filled in only once, and an undispatched call executes once. The final model can read the results of the first two steps, the unknown result and the results of the catch-up calls.
- The single machine reclaims the complete old-lease snapshot before dispatching any recovery task, unconstrained by the patrol batch cap or by the old holders' node ids, and the leases newly created by the recovery tasks are not reclaimed in this round; the cluster takes no valid lease away, even when the holder's node id is the same. Both, once they have obtained the execution right, complete the original run through the same takeover entry.

## Independent fault acceptance

The following targets remain part of the overall deployment-isomorphism acceptance. Each is bound to the test that really executes the corresponding fault; a fault probe is not bound as evidence of this scenario's whole story.

| Acceptance target | Separate scenario |
|---|---|
| A failed transaction commit leaves no fact, notification or unusable connection behind, and can be recovered afterwards | [Commit failure recovery](store-commit-failure-recovery.md) |
| Transient contention and permanent errors are classified by a unified contract, retries are bounded and success is not faked | [Storage error classification parity](store-error-classification-parity.md) |
| A read-only snapshot forbids writes, and a failed read cannot pass itself off as a normal result | [Read-only store snapshot](store-read-only-snapshot.md) |
| A cursor that cannot continue reading goes to the unified snapshot recovery, and the client does not recognise the backend | [Event cursor recovery](event-pipe-cursor-recovery.md) |
| A failed live snapshot read MUST report the error explicitly, the event stream sends an error and disconnects, and it cannot pass itself off as an empty snapshot | [Snapshot failure signalling](live-snapshot-failure-signaling.md) |
| Live channel faults are reported by the port contract; live write-failure counts are isolated and do not block the model, tools or renewal, and reliable reads and writes do not fake success | [Redis fault isolation](redis-failure-isolation.md) |
| The live body tail obeys the same character and length contract across live components | [Live body tail parity](live-unicode-tail-parity.md) |

The formal evidence of a complete process termination and restart continues to be carried by [Takeover after a node crash](takeover-resume.md) and its already-bound local and cluster process tests; this scenario uses explicit interruption points and database-side clock advancement, and does not repeat long waits. The half-finished body gathered at stop is compared only on the content obtainable under the live contract at that moment, and is not required to be word-for-word identical after different volatile losses; this item likewise remains carried by the stop and live-fault scenarios.

Assembly, operational readiness checks and device connection may choose an implementation by explicit declaration; execution decisions do not change with the infrastructure type. Shared behaviour tests verify observable semantics, and do not replace behaviour evidence with text matching against the implementation source.

## Glossary

- Deployment isomorphism, execution core: as defined in runtime facilities spec N-13.
- Port contract: the inputs, results and failure and recovery semantics a component promises its caller.
- Old-lease snapshot: the set of all old execution rights when recovery begins, not including the execution rights the recovery tasks create afterwards.
