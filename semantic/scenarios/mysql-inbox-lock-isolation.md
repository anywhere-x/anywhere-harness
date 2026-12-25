---
id: mysql-inbox-lock-isolation
title: The row lock on one inbox message does not block another session's intake
proves: [IB-04, L-01]
edge: []
---

English | [中文](mysql-inbox-lock-isolation.zh.md)

## Given

In MySQL, each of two sessions has one committed message awaiting reading, and the inbox holds very few records.

## When

1. In one database transaction, lock the first session's message awaiting reading, and keep that transaction open.
2. Advance the second session through the ordinary claim entry, confirming that both the intake and the run start have been committed.
3. Release the first session's row lock, then check both sessions' inboxes and journals.

## Then

- The second session obtains the execution right and completes its intake while the first session still holds the lock.
- The second session reads in only its own message, and `run.started` and `input.received` are committed in the same batch.
- The first session's message still awaits reading, with no new run or intake record.

## Glossary

| Term | Meaning |
|---|---|
| Row lock | The exclusive access a database reserves for a record being processed. |
