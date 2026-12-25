---
id: device-restart-state
title: A device restart keeps no state: the process table is emptied, and old ids are handled as non-existent and closed out as lost
proves: [DV-06, BP-05, BP-07]
edge: [执行设备环境：设备重启]
---

# A device restart keeps no state: the process table is emptied, and old ids are handled as non-existent and closed out as lost

English | [中文](device-restart-state.zh.md)

## Given

Reproduce with one real engine process plus a scripted model service. On device `dev-r` there is background process `p-77`
registered by the engine, and the engine's waiter is waiting for it; the device has restarted. The device knows no session,
agent or journal; it remembers only the process ids it started itself (DV-05, DV-06).

## When

1. The device keeps no engine state: the process table is in device memory and empties on restart; the row the engine registered is still
   in the background-process table (DV-06, BP-05).
2. The engine's waiter later asks about `p-77`: the device reports "no such id" — guessing nothing, pretending nothing is still there.
3. The waiter gets "no such id" and closes out as lost: it deletes the registration row and the notification enters the inbox (BP-03,
   BP-07).
4. If the user abandoned these registration rows before this, the session can still be archived (BP-05) — the bad rows have an exit.

## Then

- After a device restart every old id is "no such id", and the error is handed back truthfully (DV-06).
- The outcome is waited out by the engine: the device handing back "no such id" is lost, relying on no supplementary notification from the device
  (BP-07, DV-05).
- Abandonment is the other exit that releases a hanging registration; after abandonment archiving is unobstructed (BP-05).

## Glossary

- **Abandon**: the act by which the user releases registration rows through the abandon endpoint; it kills no process on the device.
- **Lost**: the outcome when the device reports "no such id" or the exit status cannot be obtained (the device was restarted).
