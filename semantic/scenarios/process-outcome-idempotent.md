---
id: process-outcome-idempotent
title: Idempotence of outcome closing: the waiter settles only once, a missing registration row counts as already handled, abandonment and takeover re-run
proves: [BP-03, BP-05]
edge: [执行设备环境：用户重复放弃同一批进程, 执行设备环境：同一次 `ShellTaskKill` 被节点接手重跑]
---

# Idempotence of outcome closing: the waiter settles only once, a missing registration row counts as already handled, abandonment and takeover re-run

English | [中文](process-outcome-idempotent.zh.md)

## Given

Reproduce with one real engine process plus a scripted model service. Background process `p-31` is already registered on device
`dev-a`, and the engine has started a waiter for it — the device is a controlled end and delivers nothing to the engine
(DV-05); the outcome is one the engine **waits out** (the BP-07 section: `local` directly waits for the child process, `http`
long-polls the `exited` of `read_process_log`).

## When

1. The waiter reads the `exited` the device hands back, decides "normal exit" (exit code 0), and calls `settle`:
   write the inbox notification and delete the registration row, both in the same transaction (BP-03).
2. The same outcome is settled twice — a waiter rebuilt after a node takeover decides the same outcome once more: at the second
   `settle` the registration row is already gone, it returns "already handled", writes no second notification and rebuilds no row
   (BP-03).
3. The user abandoned `p-31` first, and the waiter decides the outcome only afterwards: the registration row is deleted, and this `settle` closes out as
   "already handled", entering no inbox (BP-03, BP-05).
4. The user repeatedly abandons the same batch of processes: idempotent — a row already gone counts as "already abandoned" (BP-05).
5. The same `ShellTaskKill` is re-run by a node after takeover: the row is already gone, it returns completed as already abandoned, retrying
   nothing on the device (BP-05).

## Then

- The outcome path has only one writer (the waiter), and settlement takes effect only once: a repeated settlement gets "already handled",
  producing no second effect (BP-03, BP-05).
- When the registration row is gone it closes out as "already handled": treated as no error, rebuilding no row, sending no further notification (BP-03).
- Abandonment and takeover re-run are idempotent in both directions, and a replay raises no error (BP-05).

## Glossary

- **Waiter**: the process-level object in the engine waiting for some background process's outcome, neither persisted nor in the journal; after deciding
  the outcome it calls `settle` once (BP-03).
- **Settle**: the step that lands the outcome as a fact — write the inbox notification and delete
  the registration row in the same transaction.
