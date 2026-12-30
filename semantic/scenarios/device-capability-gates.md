---
id: device-capability-gates
title: The four gates of device capability: not reachable, not reported, version too old, disconnected mid-execution
proves: [DV-02, DV-04, EX-04]
edge: [执行设备环境：能力查询失败, 执行设备环境：设备没报告某项能力，工具却要用它, 执行设备环境：设备协议版本过旧, 执行设备环境：执行中途设备断线]
---

# The four gates of device capability: not reachable, not reported, version too old, disconnected mid-execution

English | [中文](device-capability-gates.zh.md)

## Given

Reproduce with one real engine process plus a scripted model service. The agent's current device `dev-x`
reports its own capabilities and protocol version.

## When

1. The capability query fails: all of that device's tools fail, `DEVICE_UNREACHABLE` (DV-02)
   — not trying each tool for its error; one unreachable machine stops the whole machine.
2. A device with no usable Shell is asked to run a process: it fails on the spot, `DEVICE_UNSUPPORTED`,
   sending no request (DV-02) — a gate before the request, not an error on the device.
3. The device protocol version is too old: the connection is refused, `DEVICE_PROTOCOL_TOO_OLD`, and the refusal
   names the version this build requires — never the one the device is already on (DV-04).
4. The device disconnects midway through execution: the call ends with a failure and an error code; the process on the device runs on as before
   (DV-07, EX-04) — a disconnect does not equal killing the process.
5. The device connection times out: the call fails, `DEVICE_UNREACHABLE`, with no automatic retry (EX-04).

## Then

- The three error codes each correspond to one cause and are not mixed up (DV-02, DV-04, EX-04).
- After a disconnect nothing is left hanging on the device side: the process is still there, waiting for the next output read (DV-07).

## Glossary

- **Capability**: the file/run categories and run facts a device explicitly declares; tools use it for pre-request validation.
