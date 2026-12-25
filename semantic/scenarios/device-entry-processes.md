---
id: device-entry-processes
title: Process listing, log stream and stop: the registration row is the only authority, and the engine's waiter waits for the outcome
proves: [DO-12, DO-13, DO-14, DV-17, BP-07]
edge: [服务接口：看日志时进程已经结束、结局已判出, 服务接口：看日志途中设备断线, 服务接口：停止一个已经退出、结局还没判出的进程, 服务接口：停止成功, 服务接口：看日志时进程还在跑、暂时没有输出, 服务接口：进程输出很多、一直没人看日志]
---

# Process listing, log stream and stop: the registration row is the only authority, and the engine's waiter waits for the outcome

English | [中文](device-entry-processes.zh.md)

## Given

Reproduce with a real engine process plus a scripted model service. In session `s-91` agent `m`
has started background process `p-1` on a device declared in the request configuration
(`while true; do echo tick; sleep 1; done`, described as "heartbeat script"), with its
registration row in the background-process table; `p-0`'s outcome has already been determined and
its registration row deleted. The device's connection definition is not in the registration row:
reading output and stopping connect on the spot to the device definition of the same name in that
agent's current effective configuration (BP-02).

## When

1. `POST /v1/sessions/processes/directory` (body carrying `session_id`): the current registrations page
   hands back `p-1`'s agent id, process id, device, note, registration time and the run status
   confirmed by the device. Closed-out starts remain in the history page.
2. `POST /v1/sessions/processes/log` (body carrying `session_id`, `agent_id`,
   `process_id`, `offset`): an event stream (SSE, same format as SV-03). One `log`
   event per output segment `{data, next_offset}`; after a disconnect, continue reading with the
   last `next_offset` and what is obtained is the subsequent content. `p-1` is still running: the
   stream does not end, one `log` is pushed as soon as each `tick` is output, and it stays open
   while there is no output in between (the engine asks the device for the next segment with a
   log read that waits, not re-reading at a fixed interval, DV-17).
3. The device disconnects midway through viewing logs: after sending the `end` event
   (`reason: "device_unreachable"`) it closes the stream — the product reconnects and continues
   reading with `next_offset`. A disconnect is not an outcome: the registration row does not move,
   and the engine's waiter goes on waiting with backoff (BP-07).
4. `POST /v1/sessions/processes/log` pointing at `p-0`: the registration row is absent, rejected
   as `PROCESS_NOT_FOUND` with JSON 400 — it does not become an event stream.
5. `POST /v1/sessions/processes/stop` (body carrying `session_id`, `agent_id`,
   `process_id`): the process is stopped on the device per the registration row's device, handing
   back `stopped`. The registration row does not move and no journal is written: the engine's
   waiter then reads that the process has exited, determines the "stopped" outcome, deletes the
   row per BP-03, and the agent receives the notification as usual.
6. Stop a process that has already exited but whose outcome is not yet determined: hands back
   `already_ended`; the registration row stays until the outcome is determined or the user gives up.
7. Stop a process not in the registration rows: hands back `not_found`; the device cannot be
   connected to: rejected as `DEVICE_UNAVAILABLE`.
8. The log stream reads to the end and the device hands back `exited`: after sending `end`
   (`reason: "exited"`) it closes the stream. The log stream only follows output; determining the
   outcome and deleting the registration row are still the waiter's (DO-13, BP-03).
9. Another process is started on a reachable HTTP running device. The product takes its start call
   id from the list and opens the log. The process exits during observation; after the waiter has
   closed it out, the product reads the same start call back from a non-zero byte position of the
   original stream. The product adds an execution environment variable for later commands in its
   configuration for that device, and reads the same start call back once more.

## Then

- The product takes the start identity from the directory's registrations page or history page (DO-12).
- The log continues by byte position: `offset` and `next_offset` are both positions given by the device (DO-13).
- The log stream follows until the process exits: while the process is still running the stream does not end, and new output is pushed as soon as it is produced (DO-13).
- A process whose output exceeds 64KB with nobody reading the log goes on to exit as usual, and the outcome is determined as usual; reading the log afterwards with the cumulative byte position, the positions are not scrambled (DV-17).
- Stop only stops the process: it deletes no registration row and writes no journal; the outcome is determined by the waiter from the facts the device hands back, and only then is the row deleted (DO-14, BP-03, BP-07).
- Disconnect and exit are told apart in the log stream: the two `end` reasons `device_unreachable` and `exited`, neither substituting for the waiter determining the outcome (DO-13, BP-07).
- Output and byte positions of the original stream on an HTTP running device obey the same contract as local ones. While the original Runtime still holds the process handle, both the read while registered and the continued read after close-out use `process.log`, with no need for ordinary file read permission (DO-13).
