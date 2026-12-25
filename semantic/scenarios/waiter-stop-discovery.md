---
id: waiter-stop-discovery
title: A node stopping cancels only the local wait, and the surviving node keeps discovering unfinished registrations
proves: [BP-11, BP-03, BP-08]
edge: [执行设备环境：节点关闭时设备长轮询、取退出事实或读摘要仍未返回, 执行设备环境：原登记节点退出，而幸存节点早于登记已启动]
---

English | [中文](waiter-stop-discovery.zh.md)

## Given

The background process is already registered with a stable session, agent, device, process and start-call identity. The device long poll keeps the 30-second semantics; the process is unfinished, and another engine node that has already started has no waiter for this registration yet.

## When

1. Close the waiter while blocked respectively in a cold capability query, a long poll, fetching the exit fact, the summary head, a length probe and a tail read, releasing the native RPC only afterwards; the blocking is controlled by events of the adapter port's stand-in.
2. A self-built engine child process receives SIGTERM in the same native long-poll black hole.
3. The surviving node first completes a round of routine patrol, then another connection submits a new registration; let the surviving node keep maintaining without restarting it.
4. Repeat the maintenance to verify this node's deduplication, then let the device hand back the fact of exit code 0 and check the inbox notification.

## Then

- A local stop cancels the device await in time and lets the waiting thread exit, and the native RPC can keep waiting in the background; it stops no device process, and settles no late result nor deletes no unfinished registration. A late result of the cold capability negotiation cannot trigger a later log read, exit-fact fetch, summary or stop request.
- The self-built engine can respond to SIGTERM with exit code 0 within the deadline, not held by the interpreter-exit wait of the native RPC.
- The already-running surviving node discovers the missing waiter from the registration facts, and the device still responds by the original long-poll protocol; the same registration does not start this node's waiter twice.
- After the device ends, it produces only one notification by the original start identity and deletes the registration, and later maintenance does not settle again; the shut-down node discovers no new work.

## Glossary

- **Local wait**: the asynchronous task in the engine process waiting for the device's answer, independent of the device's physical process.
- **Registration discovery**: routine maintenance reads the unfinished registration facts, reusing the existing rebuild entry to start the waiters this node lacks.
