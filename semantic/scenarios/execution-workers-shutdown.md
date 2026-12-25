---
id: execution-workers-shutdown
title: Shutdown first withdraws readiness and releases the deployment lock only after every execution process has actually exited
proves: [EW-06, L-05, N-12, S-07]
edge: [运行设施：关闭超时且执行进程未退出]
---

English | [中文](execution-workers-shutdown.zh.md)

## Given

A single main process supervises several execution processes, with tasks for model calls, tool execution and dispatches awaiting execution; there is no user stop request. One execution process can hand over normally, while another temporarily cannot exit within the shutdown deadline.

## When

1. Request the deployment's shutdown, read the readiness state while the execution processes have not yet exited, and observe the queued tasks, new tasks and the respawn behaviour after an execution process exits unexpectedly.
2. Let the healthy execution process cancel advancing and complete its hand-over; while the other execution process is still alive, try to start a second single deployment on the same data directory.
3. After the shutdown deadline is exhausted, observe the forced termination and the confirmation of the actual exit, then start a successor deployment to recover the tasks that have not ended.
4. On another path, let the execution right change hands before the old execution process's cleanup, then let the old cleanup through.

## Then

- Shutdown first withdraws readiness and stops new dispatches and the respawn of execution processes; the model being asked is cancelled, and no new tool is dispatched. Shutdown is an infrastructure hand-over: it writes no business-failure or user-stop ending, and sends no corresponding failure or stop notice.
- Only after confirming that advancing has stopped and the drafts can no longer be committed is the execution right of an unfinished run released by the original credential. The living execution process is still protected by the deployment lock, and the second single deployment is refused; a shutdown timeout or a termination signal having been sent MUST NOT be treated as the process having exited.
- The execution process that timed out is terminated and reaped; only after every execution process has actually exited is the main deployment lock released and the owned infrastructure ended; the successor deployment can obtain the lock and continue the original run without requiring the user to resend.
- A late cleanup deletes no new holder's execution right, and fills in no ending for a run that has changed hands or already ended. Each run ends with only one real business ending.

## Glossary

- Shutdown hand-over: as in lease spec L-05, this node stops advancing and leaves the unfinished runs to the successor.
- Actual exit: the operating system has confirmed that the execution process has ended and been reaped; the shutdown method returning or a termination signal having been sent is not sufficient proof of either.
