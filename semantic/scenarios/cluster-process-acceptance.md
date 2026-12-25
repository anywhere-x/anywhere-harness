---
id: cluster-process-acceptance
title: Two engine processes carry on conversations, catch-up reading and failure takeover through a non-sticky load balancer
proves: [N-08, L-04, S-07, CF-17, SV-03, BP-03, BP-08, BP-11]
---

# Two engine processes carry on conversations, catch-up reading and failure takeover through a non-sticky load balancer

English | [中文](cluster-process-acceptance.zh.md)

## Given

Run this scenario separately with an isolated PostgreSQL or MySQL. Each time start two independent engine processes
sharing the database, Redis, the transport key, the master keyring and the registration credentials. Node identity,
working directory and listening port are each independent. The two nodes and the replacement process use the same
source revision. Nodes MUST NOT use a local device; use the test HTTP Device and a local Mock model. After the
nodes report ready, the test HTTP proxy distributes requests by round-robin. TLS is terminated by the deployer.

## When

1. The product submits the same-numbered create request to both nodes with the same JWT and gets the same session.
   The product takes the transport public key from one node, then submits the complete configuration carrying the
   encrypted model key to the other node. While the input is still pending, resubmit the same request across nodes,
   and the two nodes look up the original number and the pending queue respectively. After the engine's intake, the
   Mock checks that the actual request carries the correct model key.
2. The product saves the opening screen's observation cursor, subscribes to the session on one node, receives the
   complete live preview snapshot and one model output preview, then disconnects. Another observation connection
   stays open. The model keeps waiting; the product submits a pending input with an explicit request id, then
   reconnects from the other node with the earlier cursor. After receiving the persistent update for the new input,
   withdraw it and keep consuming the next update.
3. In an independent session keep the model waiting, send SIGTERM to the node the database declares as the actual
   holder, and watch it close the HTTP listener. The model's release gate stays closed, and the original holder
   process exits with a normal status code. The surviving node takes the execution right and makes a second
   request to the model for the same run. Confirm there is still only the original execution start record and that
   it is not yet closed out, then open the model's release gate and read the final state from the surviving node.
   Then start the replacement process; once it is ready it rejoins the round-robin, keeps reading committed facts
   and starts new conversations.
4. While a model call has not yet finished, forcibly terminate the execution-right holder node the database
   declares. The surviving node takes over by the production 30-second lease and ordinary patrol, calls the model
   again and ends the original execution without modifying the lease expiry time; attempt one commit with the old
   holder's credentials and confirm it is refused and the original facts are unchanged.
5. Through the round-robin proxy use 8 worker threads to handle mock single-turn conversations for 20 independent
   sessions, and record the aggregate success rate, latency and failure recovery time; do not call this sample a
   capacity verification of 20 sessions in flight at once.
6. In another independent session, the model starts a background task on the HTTP device waiting for the test to
   release it, through the real Bash tool. The model's second phase keeps the execution active; after confirming
   the persistent background registration and the actual holder node, let the original execution end normally as
   idle. Stop the original holder node, then release the device task; the surviving node was already ready before
   the registration, and throughout the process do not restart it, do not call the recovery entry manually, and
   do not modify database facts.

## Then

- Both nodes accept the same JWT and the same pending request, and the queue keeps only one original input. After
  intake both nodes look up the same result by the original number, and the timelines agree. The database stores
  only the model key sealed by the master keyring. The original input is taken in only once and triggers one
  execution.
- The first frame after reconnecting is a `live_snapshot` with no cursor, containing the same still-valid model
  output preview. The first persistent `update` contains the input accepted during the disconnection, and its
  cursor equals the other node's opening-screen current cursor; acknowledged original input entries are not
  replayed. The subsequent withdrawal update advances the cursor, and after the execution ends both nodes'
  timelines agree with the database.
- A normal shutdown withdraws readiness or closes the listener first; while the model's release gate has not yet
  opened, the original holder process has already exited with status code 0, the surviving node holds the
  execution right and makes the second provider request for the same run, and at this point there is no
  `run.ended`. After release there is exactly one `run.started` and one `run.ended` whose outcome is `completed`,
  the provider call count is exactly 2, and a node shutting down generates no failed or interrupted terminal
  state. The replacement node takes traffic only once it is ready, facts committed before the replacement are
  still there, and new operations can complete.
- The surviving node takes over the execution right the database declares and continues the original execution,
  leaving only one execution start record, with consecutive journal sequence numbers and a successful final
  result.
- All 20 sessions succeed, and the result serves only as local mock concurrency smoke evidence; the aggregate
  file contains no session ids, keys, credentials or message bodies.
- The device task is still running after the original engine ends; after the task really exits, the long-running
  surviving node discovers and settles the registration within the normal fallback deadline, and delivers and
  takes in the outcome exactly once to the original agent. The notice keeps the original launch call, device,
  process and outcome declaration; the registration is deleted, the original execution is not reopened, and the
  follow-up execution triggered by the outcome completes normally. Do not count launch recovery after restarting
  the surviving node as discovery fallback.
- When the test ends it reliably cleans up the device tasks, engine processes, threads, sockets, temporary
  configuration, database data spaces and Redis test keys it created itself, without affecting global services and
  other sessions.

## Glossary

- **Non-sticky load balancing**: adjacent requests of the same product may be distributed to different nodes,
  without relying on in-node session state.
- **Ready**: the node declares the necessary dependencies and patrol available and can start receiving traffic.
- **Takeover**: a node takes an execution right that has been released or expired and continues the same
  unfinished execution by the existing facts.
- **Observation cursor**: the position of persistent updates the product has acknowledged; after a
  disconnection, session updates are requested from that position.
