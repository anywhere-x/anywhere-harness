---
id: execution-workers-parent-loss
title: After the main process is killed, an execution process recognises that parent control has ended and exits
proves: [EW-06, N-12, L-05, S-07]
edge: [运行设施：主进程强杀后执行进程仍在运行]
---

English | [中文](execution-workers-parent-loss.zh.md)

## Given

A local SQLite single deployment is ready; the main process supervises at least two execution processes, among them model or tool tasks that have not ended. The startup boundary holds the fixed deployment-exclusive guard and explicitly authorises local_exclusive_reclaim; the local deployment lock / child_guard keepalive inherited by the execution processes covers every real exit. The lock taking and the recovery barrier that follow in this story apply to that local-exclusive precondition. `cluster` competes by `expired_only` only, with no deployment guard. The parent control channel can be held only by the real parent process; no other execution process holds a copy of the channel that would mask the parent's disappearance.

## When

1. Kill the HTTP main process forcibly, without actively sending the execution processes a normal shutdown message; in a controllable window while one execution process has not yet actually exited, try to start a successor single deployment on the same data directory.
2. Observe each execution process's response to the end of the parent control channel, until they stop claiming, cancel advancing and actually exit.
3. Start the successor deployment and let it obtain the deployment lock, complete the startup recovery barrier and continue the original tasks; on another path only disconnect the parent control channel and verify the same exit behaviour.

## Then

- The parent's disappearance is recognised through the parent control EOF, without depending on reaching the HTTP again or waiting for the business model to return; every execution process stops taking new claims and exits, leaving no orphan that keeps executing out of supervision.
- While the old execution processes are still alive the deployment lock protection remains in force; the successor single deployment cannot recover early or reclaim the old execution right, and the successor is allowed to obtain the lock only after every one has actually exited.
- Losing parent control is an infrastructure exit; it forges no business-failure or user-stop ending. The successor deployment continues from the original persistent commit point; a dispatched tool whose result is missing is handled by the existing result-unknown rules, and its side effect is not replayed automatically.
- Both killing the parent forcibly and losing the parent control connection end the execution processes; a repeated start and recovery revives no old executor and produces no second run start.

## Glossary

- Parent control EOF: the private parent control channel ends explicitly, by which an execution process recognises that its supervisor is gone.
- Orphan executor: an execution process that keeps taking tasks or keeps advancing after losing the main process's supervision; this scenario requires that none exist.
