---
id: fixed-mcp-unavailable-device
title: When the fixed device is unavailable for MCP, nothing is sent to another device instead
proves: [TL-28, TL-30]
edge: [工具与权限：固定设备引用未知、离线、凭证无效或宿主拒绝操作]
---

English | [中文](fixed-mcp-unavailable-device.zh.md)

## Given

The fixed-device HTTP MCP declares an explicit execution device. The agent has another available device as its workspace.

## When

1. Prepare the tool source with an unknown device reference, a device where the host explicitly forbids MCP, a device with invalid credentials, and a device that is offline, respectively.
2. Wait for the four runs to end persistently, read the tool source discovery records and check the requests the upstream actually received.

## Then

- Every tool source discovery fails explicitly, keeping `DEVICE_NOT_FOUND`, `PERMISSION_DENIED`, `CREDENTIAL_INVALID` and `DEVICE_UNREACHABLE` respectively.
- No tool is dispatched and no external wait is opened. The upstream MCP receives no connection or call, and neither the workspace device nor the engine executes on its behalf.

## Glossary

| Term | Meaning |
|---|---|
| tool source discovery | At the start of a run, confirming whether an external tool source is available and the manifest it provides. |
