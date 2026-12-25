---
id: archive-close-active
title: An explicit archive winds down all runs atomically, and restore does not run old tasks automatically
proves: [AR-01, AR-02, AR-03, AR-08, AR-12, AR-13, AR-15, S-05, O-03, O-04, BP-05, SK-07, SK-09]
edge: [地基：显式收尾归档遇到执行、投递、排队输入与后台进程]
---

English | [中文](archive-close-active.zh.md)

## Given

In an isolated test session the main agent and subagents are running or suspended; there are also agents that are idle but hold the execution right, unread user tasks, accepted-but-not-yet-effective dispatches and results, and background-process registrations whose device identity has changed or that cannot be connected to.

## When

1. First check archiving with the default, then explicitly request wind-down archiving; provide an invalid flag, no authorisation or another product identity respectively.
2. Make archiving race with message admission, run start, late tool results and delivery taking effect; manufacture failures at delivery taking effect, run wind-down, registration abandonment or midway through packing.
3. Let archiving succeed or roll back in the outer transaction, observing the stop hints, live progress and background waiters; manufacture a failure in the post-commit accelerated notification.
4. Retry archiving, cancel archiving and retry, then patrol and judge the wake; afterwards send a new user request.
5. Run the same new pattern through the real HTTP SDK and Runtime, and read the structured blocking object in the default rejection.

## Then

- The default archive keeps rejecting; the explicit wind-down ends all running and suspended runs within one transaction, compaction and tool calls close correctly, all leases are released, and background registrations are abandoned but the OS process is neither force-killed nor given a fabricated completion.
- Accepted deliveries are materialised as target facts in production order; a dispatch not yet taken effect creates a real idle subagent, the task does not execute, and stop-derived results also enter the main agent's inbox, with no orphaned tool or subagent references.
- After archiving succeeds, all hot writes are rejected; if any wind-down or packing step fails, the facts, leases, deliveries, registrations, archive block and live progress stay as they were, and the outer rollback sends no stop hint and cancels no waiter.
- Only after the successful commit are stop hints sent, the corresponding live progress cleaned up and waiters cancelled; the archive facts can confirm the termination; a notification failure does not turn a committed archive into a failure.
- All unread messages keep their identity, content and arrival order and are explicitly not woken; after cancelling archiving, patrol does not automatically start the model or tools. A new user request can still start a run on its own initiative. Archive and restore retries produce no duplicate termination or marker, and the retention is still decided by the original request.
- Invalid arguments, permissions and missing sessions are still genuinely rejected. The SDK serialises the explicit wind-down option as a boolean, and reads session-activity status, number of pending answers and number of queued inputs from the HTTP rejection receipt.
