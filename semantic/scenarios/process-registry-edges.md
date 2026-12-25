---
id: process-registry-edges
title: Five boundaries of the process registry: archiving blocks on running processes, rewind does not withdraw a registration, a move to background shares the registration, rows without a workspace, an id that also exists on another device
proves: [BP-06, BP-04, BP-02, BP-01, BP-07, RW-07]
edge: [执行设备环境：归档时还有后台进程在跑, 执行设备环境：回退掉了启动后台进程的那一步, 执行设备环境：前台运行的命令中途转到后台, 执行设备环境：升级前登记的行没有空间, 执行设备环境：进程编号在登记的设备上不存在（读输出或停止时）, 执行设备环境：同一进程编号在另一台设备上也存在, 执行设备环境：后台进程持续输出（构建、dev server、`tail -f`）, 执行设备环境：设备损坏，后台进程的结局永远等不回来]
---

# Five boundaries of the process registry: archiving blocks on running processes, rewind does not withdraw a registration, a move to background shares the registration, rows without a workspace, an id that also exists on another device

English | [中文](process-registry-edges.zh.md)

## Given

Reproduce with a real engine process plus a scripted model service.
The main agent `m` has started a background process `p-52` on the device `dev-a` declared in the request
configuration.

## When

1. Background processes are still running at archive time: the archive is refused, listing the agent id, the
   process id and an explanation (BP-06).
2. The step that started the background process is rewound away: the registration is unchanged; after the process
   ends the waiter decides the outcome as usual, and the notice goes into the inbox as usual (BP-04, RW-07) —
   what a rewind withdraws is the context, not the external fact.
3. A command running in the foreground moves to the background midway: it is declared in this call's outcome row,
   and the registration method is the same (BP-02).
4. Rows registered before the upgrade have no workspace: reading output and stopping are refused before dispatch
   as "device cannot be determined"; the user abandons and starts again (BP-01).
5. The process id does not exist on the registered device (when reading output or stopping): the device reports
   the error by its own primitive, and the error is handed back to the model; the engine does not change the
   registration or guess another device (BP-01, BP-07).
6. The same process id also exists on another device: it is not operated on by mistake — reading output and
   stopping go only to the device the registration row declares (BP-01).
7. A background process keeps producing output (a build, a dev server, `tail -f`): reading output returns what
   exists within the total-volume and total-duration upper bounds, without waiting for the process to end
   (BP-07).
8. The device is broken and the outcome can never be waited back: the waiter keeps waiting with backoff and
   gives up after a cumulative 300 seconds; after the user abandons these processes through the abandon endpoint
   the session can be archived, and the processes on the device are not stopped (BP-05, BP-07).

## Then

- The registration row is the process's authoritative ownership: device, id and explanation are all on it, and
  same names elsewhere are not confused (BP-01).
- A session with a live process cannot be archived; abandoning is the way out (BP-06, BP-05).
- Rewind does not withdraw external facts (BP-04, RW-07); continuous output is readable within bounds (BP-07).
- The outcome is waited out by the engine: a broken device does not "send an outcome over", it only leaves the
  waiter waiting on, until abandoning closes it out at the end (BP-07, BP-05).

## Glossary

- **Registration row**: a row in the background-process table: id, owning device, explanation and registration
  time.
