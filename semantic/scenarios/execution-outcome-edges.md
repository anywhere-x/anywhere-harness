---
id: execution-outcome-edges
title: Outcome boundaries: an unknown side effect is not retried, a duplicate outcome is blocked, streams may be lost but the result must arrive, large files go by path
proves: [EX-02, EX-03, EX-05, EX-07, EX-06]
edge: [执行设备环境：同一调用编号的请求重发, 执行设备环境：一个调用出现了第二条结局, 执行设备环境：执行中设备流式输出, 执行设备环境：工具输出一个 2GB 的文件, 执行设备环境：设备受理了请求、结果要过一阵才送回, 执行设备环境：后台进程的启动请求被重发（同一调用编号）]
---

# Outcome boundaries: an unknown side effect is not retried, a duplicate outcome is blocked, streams may be lost but the result must arrive, large files go by path

English | [中文](execution-outcome-edges.zh.md)

## Given

The test verifies device behaviour and engine facts separately through the local device adapter, the tool execution port and the journal commit port.
The device explicitly declares `request_dedupe=false` and keeps no request result.

## When

1. An explicit second delivery of the same request may execute again. On a disconnect or a missing response, the client does not automatically retry a side-effecting operation whose result is unclear; the stable identity is used only to pair request and response (EX-02).
2. A second outcome appears for one call: source-key uniqueness refuses the duplicate landing; after a stop or takeover, the original executor's commits are blocked by the execution right.
3. Streamed output is produced during execution: live output is relayed to the bus and not replaced if lost; the final result is handed back as usual.
4. The tool produces a large file: the result carries only a device-path reference, reading the file is the next device operation, and the large data is not stuffed into the tool result.
5. The outcome is written only after this request's result has been handed back, establishing no independent late-result channel.
6. When a background start gets no response, there is likewise no automatic resend, and a missing response is not interpreted as the device not having started the process. The outcome notification closes idempotently on the basis of the registered start identity.

## Then

- The device provides no request deduplication or restart-recovery proof, and an unknown side effect is not automatically retried.
- The same tool call has only one outcome; whether the device executes again changes no engine commit constraint.
- Live output may be lost, and the result MUST close out by this request; large data uses a path reference.

## Glossary

- **Unknown side effect**: the state where the request may have executed but the caller has not obtained the complete result.
- **Duplicate outcome**: the terminal state a second commit attempt for the same tool call, controlled by the engine's source key and execution right.
