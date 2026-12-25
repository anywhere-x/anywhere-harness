---
id: process-fact-reads
title: Reading process facts
proves: [DO-12, DO-13]
edge: [服务接口：同一会话累积大量与后台进程无关的流水和未读消息, 服务接口：指定同编号的旧启动调用读日志]
---

English | [中文](process-fact-reads.zh.md)

## Given

The session has several agents, with both registered processes and unread and consumed process outcomes. The history also has a large number of ordinary tool results and messages, and another agent has used the same process id.

## When

1. The product opens the session process directory and reads the pages it needs by start position.
2. The device has reused the process id within the same Runtime. The product designates the original start call to view the old log, then omits the start call to view the current log.
3. After the current process closes out, the product again omits the start call to view the log.

## Then

- The directory hands back bounded current-registration and history pages, with the unread and the consumed outcomes consistent. The storage reads the committed directory directly.
- The old log takes only the designated call's start declaration and the necessary reuse evidence, reading by the path recorded for that start. When the call is omitted, the active registration takes precedence. After the active registration disappears, a request that cannot be uniquely located is rejected as `PROCESS_NOT_FOUND`.
