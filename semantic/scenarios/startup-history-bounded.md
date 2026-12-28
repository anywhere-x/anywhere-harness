---
id: startup-history-bounded
title: Completed history does not inflate the current-state reads of startup and patrol
proves: [P-02, A-05, L-11, BP-11, AR-04, SK-13, N-08]
---

English | [中文](startup-history-bounded.zh.md)

## Given

The engine uses an isolated SQLite or PostgreSQL test store. An agent has a large number of ended wait journals, and one currently suspended wait folded out through the real commit entry; no real model or user database is connected. There are also more than one page of old leases, process registrations and due archive blocks.

## When

1. Run the complete patrol separately with zero and with ten thousand ended blocking-history records, and start the HTTP service with the real `packages/engine/crates/engine-server/src/main.rs` and read `/healthz`.
2. Add a currently due block after the large ended history and run the first patrol round; on the other side answer an already-read candidate first, then answer again with the old candidate.
3. Stop the recovery thread at the event gate for reading a lease page while the main thread keeps returning, and add a new lease held by the current node; release the gate and let recovery complete. Request a stop separately with a very short shutdown deadline while blocking on the first lease page and on the page after 100 items have been claimed; after the shutdown returns, replace one claimed lease with a new HTTP credential, then release the page gate. Another time, shut down recovery after a claim.
4. Rebuild more than 100 process registrations and clean up more than 100 archive candidates round by round; read history blocks that contain a default, an empty deadline and a fallback to the call id.
5. Run the health probe while another thread holds the SQLite connection lock, probe again after it is released, then close the database connection and probe once more.

## Then

- The complete patrol of a suspended agent and the agent-list read query only the transaction-folded current view, the current inbox and the leases, and do not read the completed journals; under the two history sizes the database's virtual-machine workload stays of the same order, the real process maintains immediately in the first round, and the health probe still really executes a database query.
- A currently due block is handled in the first round, and is not queued behind the ended history; a repeated answer returns ended through the block-identity index, an unknown id still reports an error explicitly, and only one ending fact is produced.
- The process entry does not wait for the complete old-lease scan, the claims or the takeover dispatches before it listens; the old leases are paged through to the tail, and the new HTTP and patrol leases are not reclaimed again. Shutdown requests a stop at once and waits within the existing deadline; when a blocking call has not returned, it is allowed to return on timeout, but MUST report that recovery has not yet exited, keeping the deployment-owned storage available. After the page gate is released it claims or dispatches no new work, releases by credential the leases not yet handed to a worker thread, and the new HTTP credential after the same-identity replacement stays unchanged.
- The process and archive cursors cover the following page, and an existing waiter or a failed item does not hold up the first batch for ever; archiving still reviews the whole session and cleans up atomically, and a single session's actual number of blocks and bytes is not truncated by the candidate-page cap.
- SQLite and PostgreSQL have the same history pairing, deadline and paging-identity semantics; a default or an empty deadline reports no error, and an empty block id falls back to the call id. Production patrol does not periodically execute the history pairing.
- The SQLite health probe returns unhealthy after the 100ms lock-admission budget; after the lock is released the real query succeeds, and after the connection is closed it returns unhealthy — a fixed healthy result cannot cover up lock contention.

## Glossary

- **Current view**: the agent and pending-block state folded and maintained in the same transaction when the journal is committed.
- **Candidate page**: the finite number of records the database returns by stable sort position; it does not mean that a single session's bytes or all the current work are fixed.
- **Virtual-machine workload**: SQLite's instruction count for executing SQL, used to check for a change in history size without depending on a jittery elapsed-time threshold.
