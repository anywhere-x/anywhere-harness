---
id: execution-workers-worker-crash
title: Respawning a crashed execution process reclaims no other leases, and an old process cannot rewrite the result
proves: [EW-02, EW-03, EW-04, EW-06, L-04, L-09, S-01, S-03, S-07]
edge: [运行设施：执行进程崩溃后补起, 运行设施：旧执行进程恢复响应或迟到结果]
---

English | [中文](execution-workers-worker-crash.zh.md)

## Given

The main process supervises at least two execution processes, each advancing a different agent. One agent is asking the model, another is executing a tool with an external side effect, and that tool has been dispatched but has no ending. On another path an execution process may be paused until its lease expires; the local in-memory live facilities and the cloud Redis run the same story separately.

## When

1. Kill the execution process that is asking the model, and observe HTTP, the other agents and the execution process the main process respawns.
2. Observe the new execution process while the old lease is still valid, then let the old lease expire naturally and wait for ordinary patrol to dispatch the takeover; apply the same fault to the execution process holding the dispatched tool.
3. On an independent path, pause the old execution process until the lease expires, let another execution process take over and produce new live progress, then resume the old process so that its old model and tool results and its cleanup arrive late.

## Then

- HTTP stays available, the main process restores the configured count, and the new execution process obtains a brand-new node id; the other agents' valid leases and the work in progress are not reclaimed by the respawn, and no whole-database startup recovery is executed.
- While the old lease is still valid there is no second valid advancer; after the natural expiry the ordinary lease contention takes over and continues the original run. The unfinished model is asked again from the last commit point; a dispatched tool with no pending block gets result unknown filled in only once, its external side effect is not replayed automatically, and the user is not asked to resend the task.
- The old execution process, resumed after the pause, finds at renewal or at commit that the execution right has been lost, and stops the model and the subsequent dispatches; the old commit, the old live writes and the old cleanup MUST NOT overwrite or delete the new holder's results and progress.
- One run has only one start and one final ending; a call already recorded with an unknown result does not get a second result because of a late success, and an infrastructure fault is not recorded as a user stop.

## Glossary

- Old execution process: an execution process that once held the execution right but whose current credential is no longer valid; being still alive gives it no right to commit.
- Respawn: the main process starting a new execution process while not shutting down, to restore the process count declared by the configuration.
