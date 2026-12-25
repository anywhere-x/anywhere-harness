---
id: process-waiter-inmemory
title: The waiter is a process-level object: neither persisted nor in the journal, rebuilt from the registration table on restart
proves: [BP-11, DV-07]
edge: []
---

# The waiter is a process-level object: neither persisted nor in the journal, rebuilt from the registration table on restart

English | [中文](process-waiter-inmemory.zh.md)

## Given

The agent moves a command to the background (the registration before BP-05 is written: the registration row and the `tool.ended` that started it
commit in the same transaction). The engine starts a waiter for this registration.

## When

1. The waiter lives in process memory: it long-polls the device at the backoff pace of BP-07, and on reading the outcome
   (`exited`) calls `settle` to persist (the semantics of BP-03 unchanged).
2. Throughout, it writes no journal row and enters no table — the registration table holds only the registration row itself; there is no such thing as
   "waiter state".
3. The engine restarts: the waiter in the process vanishes with the process, the registration row is still there; at start the waiter is rebuilt from the registration table
   (after obtaining the file lock, before patrol), and the outcome still has someone waiting for it.
4. The user abandons this registration (BP-05): the waiter stops at once, and the process on the device runs on as before.
5. Between waiter and device there are only controlled requests such as "reading output" — the device never needs to know the engine address.
6. The device disconnects: the connection is down, and the process running on the device runs on as before; the waiter retries with the backoff of BP-07,
   judging neither ended nor lost, and once reconnected it goes on waiting (DV-07).

## Then

- No trace of the waiter is found in the journal or the tables; it is only an object in the process (BP-11).
- After the restart the outcome is settled into the inbox as usual — the waiter is rebuilt from the registration row, depending on no old process's memory (BP-11, BP-07).
- After abandonment the waiter stops and the process does not (BP-11, BP-05).
- During the disconnect no outcome is settled and the registration row stays as it was; after reconnection it goes on waiting (DV-07, BP-07).
