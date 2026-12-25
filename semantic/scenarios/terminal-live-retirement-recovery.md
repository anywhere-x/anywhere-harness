---
id: terminal-live-retirement-recovery
title: Live entries are still cleaned up by facts after an end notification is lost or the committing node exits
proves: [SV-03, SV-13, MB-02, MB-06, MB-08, N-13]
edge: [服务接口：观察提示丢失后执行已经结束]
---


# Live entries are still cleaned up by facts after an end notification is lost or the committing node exits

English | [中文](terminal-live-retirement-recovery.zh.md)

## Given

The agent has live entries, the run ended normally and the end fact is committed; the observation publication queue has limited capacity and may be filled by other sessions. Live entries have no expiry-by-timeout mechanism.

## When

1. In-flight and queued observation work of other sessions fills the queue; the target agent executes normally and ends, and its document hint is dropped.
2. Release the observation queue; patrol enumerates candidates from the live non-empty run directory, and point-queries the database for the corresponding already-committed run card, requesting compensation.
3. Compare the committing node exiting before publication, ordinary publication staying busy, and some candidates' read, document publication or live cleanup failing.
4. Keep another run outputting; reopen the session after compensation. During the scan keep committing new end facts, and add a large amount of final-state history whose live has already been cleared.

## Then

- The live entries of an ended run are cleaned up eventually, and a newly opened screen carries no old entries; a still-running run is not cleaned up. Candidates come only from the current non-empty run directory, a large amount of final-state history whose live is already cleared adds no compensation point queries, and when the directory is empty later cycles read no final-state history.
- The same observation publisher handles ordinary and compensation cleanup; the live entries of the corresponding run are cleaned up only after the document notification has successfully entered the pipe.
- A failed document publication does not delete live content early; a failed read or cleanup is also recorded as a failure, and later patrol re-reads the database facts and compensates, relying on no hint kept by the original process. The final-state point query strictly matches session, agent, run-card entry key and run_id, and returns that card's rev only when kind=run and outcome is a non-empty string; other identities, running, wrong categories or wrong types trigger no cleanup.
- The in-memory and Redis directories stay consistent as entries change; replacing the run identity, deleting a key repeatedly, clearing and rewriting in competition miss no candidate and reset no rev; the Redis candidate directory changes atomically in the same slot as that agent's document and event stream. A new instance rediscovers retained runs from the directory; old-layout (`{live-v2:…}`) positions are not read under the v3 key space: when the observation stream is reopened the engine treats it as the position having been trimmed, re-positions within the original subscription and catches up from an SQL snapshot per SV-03, and does not close the stream as a slow consumer or a generic failure.
- An ordinary full queue and sustained busyness MUST NOT squeeze out compensation; at most one candidate is handled per step, and the paging buffer holds at most one hundred entries of metadata; a failed candidate blocks no later candidate, each round captures a fixed key-space upper bound, and after scanning to the end it wraps around, not chasing the tail indefinitely because of continuous new end facts.
- The commit and run event loops wait for no observation network operation; only a fixed-capacity queue, a single publishing thread and a fixed-size scan state are used, adding no expiry-by-timeout, persistent notification table or retry set growing with the number of losses.
- After shutdown no more compensation is admitted, in-flight observation is waited for, and unexecuted requests are discovered by other nodes or, after a restart, by the non-empty live directory and database point queries.

## Glossary

- Final-state run card: the card on the database timeline that has declared the run's outcome.
- Compensation: rediscovering from committed facts the runs needing cleanup, and completing the cleanup in the ordinary documents-before-live-deletion order.
