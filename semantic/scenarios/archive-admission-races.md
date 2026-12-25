---
id: archive-admission-races
title: Archive preconditions and competing writes are decided by the same session lock
proves: [AR-01, AR-03, AR-08, AR-12, L-04]
edge: [地基：归档前提检查时新执行、投递或后台进程正在准入, 地基：执行权已取得但执行开始尚未提交]
---

English | [中文](archive-admission-races.zh.md)

## Given

The same session is accessed through two database connections; one requests archiving, and the other is admitting a run, a cross-agent delivery, a background process, an inbox message or an execution right.

## When

1. Let the admitting side hold the session write lock first, start archiving before the admission completes, then release the admission transaction.
2. As a control, let archiving hold the lock first, start each kind of admission after the conditions are checked and before packing, then finish archiving.
3. Check separately the window where the execution right has been acquired but the run start is not yet committed, and cross that right's expiry point using database time.

## Then

- When a new run, delivery or process is admitted first, archiving is rejected on its persistent facts; unread messages that arrived first are packed completely.
- When archiving completes first, admissions of runs, deliveries, processes, messages and execution rights are all rejected by the archive write ban, and no hot fact leaks into the archived session.
- A valid execution right, even with no run-start row yet, is kept as it is and prevents archiving; after expiry it no longer prevents it.
- SQLite and PostgreSQL follow the same order, and cancelling the archive still restores completely.

## Glossary

- **Admission**: a run fact begins to exist persistently; archiving MUST serialise with it to decide which comes first.
