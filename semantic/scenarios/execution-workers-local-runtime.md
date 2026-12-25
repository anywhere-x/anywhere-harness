---
id: execution-workers-local-runtime
title: Several execution processes keep full Device v11 behaviour through the one main-process Runtime
proves: [EW-05, DV-26, DV-28, DV-30, DV-31, DV-32]
edge: [运行设施：本地 Runtime 控制与观察跨执行进程]
---

English | [中文](execution-workers-local-runtime.zh.md)

## Given

The host has explicitly declared the local Runtime and the authorisation scope, and the main process is the only
owner of that Runtime; at least two execution processes access the same local device. The device's capability
report states explicitly which Device v11 operations and extensions are available, and there is also a path
where a permission is tightened or revoked.

## When

1. Query the same device's capabilities from different execution processes, and within the declared supported
   range execute file, search, asset, command, process, MCP and terminal operations; for an extension whose
   support is not declared, also issue a request and observe the explicit refusal.
2. Let one execution process start a resource with live output, then perform authorised control and observation
   from another execution process; cover the output cursor, the truncated-head gap, observation cancellation,
   and the race between a command yielding control and exiting naturally.
3. After tightening or revoking the authorisation, keep initiating execution, control and long-stream
   observation; also make one operation's IPC drop after it has been delivered, with no result returned.
4. End one execution process, then observe the resources the main process still owns from a surviving execution
   process; close the observation agent and explicitly end the whole deployment separately.

## Then

- Different execution processes see the same stable device and Runtime instance, and all v11 operations are
  forwarded by the device's real capability, identity, request and acceptance clock; control, observation and
  stream semantics are not omitted merely because the agent implements only a file or command subset. An
  unsupported operation keeps the device's explicit refusal.
- Resource control and observation point at the original resource, and the output uses absolute cursors and
  explicit gaps; cancelling observation does not end the task, yielding control does not start another physical
  command, and the race's result is the original command's explicit outcome.
- Every operation is still subject to the current authorisation, path scope and resource ownership checks; the
  device id and the private connection themselves cannot grant permission, and an old authorisation is not
  carried over after a permission is revoked. A real local capability is not copied by configuration, a response
  or cross-process copying into a reusable credential.
- A lost result stays unknown, and external side effects MUST NOT be replayed automatically. An execution process
  exiting or the observation agent closing does not destroy the shared Runtime and tasks, and a borrowed Runtime
  is still managed by host ownership; the whole deployment's explicit exit is handled by the Runtime lifecycle.

## Glossary

- Local Runtime, LocalCapability, acceptance clock and stream cursor: follow the unified Device v11 and
  authentication contract.
- Observe: read the progress of an existing resource; cancelling observation only ends the reading and does not
  mean the resource has stopped.
