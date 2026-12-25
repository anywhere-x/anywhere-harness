---
title: Runtime facilities: leases, patrol, cross-agent delivery and out-of-band notification
artifact: design
carrier: markdown
---

# Runtime facilities: leases, patrol, cross-agent delivery and out-of-band notification

English | [中文](README.zh.md)

This spec governs how the runtime facilities outside the foundation, the ones that do not enter the journal, operate. It is the layer below the [engine foundation spec](../01-foundation/README.md) (the "foundation" below). The foundation fixes **who** advances an agent and **when** it is triggered; this spec fixes how the execution right is contended for, renewed and refused, what patrol scans, how cross-agent actions are delivered, and how background processes are registered.

Constraint ids and their writing follow the foundation: uniformly "MUST / MUST NOT", an id is never reused, and when a constraint is abolished its id is kept and marked "Abolished". A constraint of the foundation is referenced by writing its id directly (for example S-05).

## Chapters

| File | Content |
|---|---|
| [`nodes.md`](./nodes.md) | Nodes and the clock |
| [`execution-workers.md`](./execution-workers.md) | A single HTTP main process supervising execution processes, the recovery barrier, private IPC and shutdown |
| [`lease.md`](./lease.md) | Leases |
| [`patrol.md`](./patrol.md) | Patrol |
| [`cross-agent.md`](./cross-agent.md) | Cross-agent delivery |
| [`notify.md`](./notify.md) | Out-of-band notification |
| [`dedup.md`](./dedup.md) | Request deduplication |

Each chapter carries its own edge and boundary scenarios, key trade-offs and glossary. Constraint ids are unique across the whole spec; cross-chapter references write the id directly.

## Layers

The chapters of this spec belong to the **orchestration layer** (the "spec layering" of the repository `README.md`); among them the port constraints in nodes and the clock (N-07..N-09) belong to the **ports**. The background-process chapter has moved to the execution device environment spec (issue Q-0001).

## Problems and goals

The foundation assumes "at most one advancer at any moment", "a crashed node is taken over" and "a cross-agent action always arrives". Without this spec those three sentences are only wishes:

- Two nodes each believe they are advancing the same agent and each writes on its own, and the journal forks;
- A node crashes and nobody notices, and the agent stays half-way for ever;
- The main agent has recorded "dispatched", yet the subagent was never created; the main agent waits for ever and nothing reports an error.

Goals:

1. **Mutual exclusion of the execution right**: at any moment at most one node can commit the rows inside an agent's run; a node that has lost the execution right always has its commits refused.
2. **A crash is always taken over**: an agent that needs advancing while nobody holds its execution right is taken over by some node within a bounded time.
3. **Cross-agent actions always arrive**: dispatching a subagent, a follow-up send, a subagent message, returning a result, stopping a subagent — each has either taken effect or is still retrying, and one that stays undelivered for long is surfaced.
4. **Out-of-band notification is a signal**: after a commit succeeds an external URL is told on the spot; when a bounded number of retries still fails, the notification is dropped and counted. Neither delivery nor order is guaranteed; for reliability the product reads the timeline by watermark.
5. **What can be computed is not stored again**: what can be derived from the journal and the views is not stored elsewhere; progress is stored only for external facts such as whether the other party received something.

## Scope and non-goals

Covers: nodes and the clock, execution-process supervision and private IPC, leases, patrol, cross-agent delivery, out-of-band notification, request deduplication, background-process registration. An execution process is a process by which the engine advances agents; background processes that tools start on the device still belong to the execution device environment spec.

Not covered:

- Authentication, rate limiting and the product protocol of the external integration layer (integration layer design).
- Routing and migration when sessions are spread over several databases (outside the premise of N-01).
- The retry policy of model providers (foundation R-02).

## Tables

This spec involves three of the tables in the foundation's table list:

| Table | What one row is | When it is deleted |
|---|---|---|
| Lease | The execution right of one agent | On release (L-05) |
| Cross-agent delivery | One cross-agent action that has not yet taken effect | On taking effect (O-03, O-04) |
| Background process | One started background process that has no outcome yet | When the outcome is determined or it is abandoned (BP-01) |

(The background-process chapter has moved to the [execution device environment spec](../04-device/README.md), issue Q-0001.)

- **TB-01** The lease, cross-agent delivery and background process keep only what is "in progress": once it takes effect, is released, has its outcome determined or is abandoned, it is deleted and no history is kept. When facts need to be traced back, read the journal.
- **TB-02** Request deduplication uses source facts, unique constraints and directly addressable commit indexes (V-26). The patrol cursor is held by the node process, and claim fields are stored with the pending-delivery row. MySQL allocates the commit-visible queue position inside the delivery transaction. A separate request ledger, patrol progress or claim table MUST NOT be built.

## Reuse and implementation constraints

1. Mutual exclusion, deduplication and atomicity use only the database's native transactions, conditional updates and unique constraints; no self-built lock service.
2. No new dependencies.
3. One module each for lease, patrol, cross-agent delivery, out-of-band notification and background process; the three tables lease, cross-agent delivery and background process each have a single writer; the commit port calls the cross-agent delivery module to write the delivery when it writes the triggering row, and calls the background-process module to register when it writes a `tool.ended` that declares a background process. Out-of-band notification builds no table.

## Acceptance criteria

1. Every constraint id corresponds to a test, a gate or a manual check item (see the invariant list [`contracts/invariants.json`](./contracts/invariants.json)); ids and list correspond one to one, checked by `.agents/skills/develop-harness/scripts/check.mjs`.
2. Concurrency test: several nodes contend for the same agent's lease at the same time, exactly one succeeds; every commit of a node that lost the lease is refused.
3. Crash tests verify that after the advancer process is killed, the agent is taken over by another node within "validity period + patrol interval", and the journal has no duplicated or missing rows. A restarted execution process does not redo whole-database recovery. Local SQLite `single` releases the deployment guard only after the admitted HTTP requests and every execution process have actually exited.
4. Delivery test: kill the process at any position before and after a delivery takes effect; every delivery takes effect exactly once in the end.
5. Out-of-band notification tests cover enqueuing after commit, bounded retries for the same delivery id, recording the drop count when the queue is full, and the session continuing to advance while a notification waits (H-01 to H-08).

## Candidate deliverables

| Result | Depends on |
|---|---|
| Lease module (contend, renew, release, forcible reclaim, verification at commit) | Foundation commit port |
| Patrol (three kinds of scan, batch cap) | Lease, `view_agent` |
| Cross-agent delivery (write, claim, take effect, retry, order, fault exposure) | Foundation commit port, lease |
| Out-of-band notification (send immediately after commit, retry on the spot, drop and count on failure) | Foundation journal, configuration |
| Request deduplication (deriving the session id, recomputing the response) | Foundation commit port |
| Background process (registration, deletion on outcome, abandonment, archive precondition) | Foundation commit port, inbox |

## Glossary

### Terms coined here

| Term | Definition | Used for |
|---|---|---|
| runtime facilities | The facilities outside the foundation that do not enter the journal: leases, patrol, cross-agent delivery, out-of-band notification, request deduplication, background-process registration | The scope of this spec |
| invariant list | A machine-readable list of constraint ids, recording the owning module, check method and status | Tracking whether each constraint already has a test or gate |
