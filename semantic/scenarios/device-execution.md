---
id: device-execution
title: Device execution: capability query, request identity, disconnect failure, background-process outcome
proves: [DV-01, DV-02, DV-04, DV-05, DV-06, EX-01, EX-02, EX-03, EX-04, BP-01, BP-02, BP-03]
edge: [执行设备环境：同一调用编号的请求重发, 执行设备环境：设备连接超时]
---

# Device execution: capability query, request identity, disconnect failure, background-process outcome

English | [中文](device-execution.zh.md)

## Given

Model script: `packages/mock-model/scenarios/device-denied.json` (the first round calls `Bash`, but the session has no usable current device; the second round wraps up after seeing the reason for the refusal).

The request configuration declares devices and the current workspace, and `Bash` acts on the `dev-1` referenced by that workspace. Device primitives are verified directly through the local adapter; the HTTP client's connection failures and request pairing are verified through its transport port, starting no second device service. The deployment configuration holds no device list (CF-13, DV-01).

## When

1. The engine obtains `dev-1` per the request configuration and queries capabilities: the device self-reports shell, file read and write and the current protocol version, and explicitly declares `request_dedupe=false`.
2. The model calls `Bash` (call id `call-1`): adjudication lets it through → `tool.dispatched` → the tool calls the device primitive, the request carrying the stable call identity, the arguments and the timeout.
3. The device hands back the execution result; the engine writes `tool.ended` by the call identity.
4. An explicit second delivery of the same request may execute again; the device remembers no request result. When the connection breaks or no response is received, the client does not automatically resend a side-effecting operation whose result is unclear.
5. The tool declares in `tool.ended` that it started a background process (process id, the device it is on, description): the commit port registers the background-process row in the same transaction (BP-02).
6. The process finishes: the engine waiter obtains the device's exit fact, decides the outcome, writes the inbox notification and deletes the background-process row in the same transaction. The device proactively calls no engine interface.
7. The device connection fails: the call ends with `DEVICE_UNREACHABLE`, with no automatic retry and no exposure of connection credentials.

## Then

- When the session has no usable current device, the file and command tools are refused before dispatch; after a workspace switch the tools use the device referenced by the new workspace.
- Device definitions come only from the request configuration; when the capability query fails the call fails, and a too-old protocol is explicitly refused.
- The stable request identity is used to pair request and response and provides no device-side deduplication or recovery guarantee (EX-02); the engine does not automatically retry a side effect whose result is unclear.
- Each tool call has exactly one outcome: source-key uniqueness refuses the second commit, and the original executor that has lost the execution right cannot keep committing. The result is handed back with this request; there is no separate late-result channel.
- A background registration exists only when already started with no outcome; the outcome is decided by the engine waiter and closed, and the registration is deleted after closing or abandonment.

## Glossary

- **Request identity**: the stable id a producer declares for one device operation, used to pair request and response.
- **Device primitive**: the file, execution, process and similar operations a device provides, not including engine tool classes.
