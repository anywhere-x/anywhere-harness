---
id: mcp-http-fixed-hidden-device-switch
title: The fixed device runs HTTP MCP, and the execution point is unchanged after the agent switches workspace
proves: [TL-28]
edge: [工具与权限：HTTP MCP 固定隐藏设备且代理切换空间, 执行设备环境：固定设备 HTTP MCP 显式声明隐藏设备]
---

English | [中文](mcp-http-fixed-hidden-device-switch.zh.md)

## Given

The configuration declares HTTP MCP `device: desktop`, where `desktop` is a device in devices.list not listed in workspaces. The URL uses that device's
loopback. There are two workspaces, on two devices; the main agent is currently in the first. The MCP needs the complete initialize, manifest and call lifecycle.

## When

1. After the engine prepares this tool source, the device Runtime connects to the loopback MCP service, performs the protocol handshake and this run's manifest discovery.
2. The product submits a configuration in the same run, selecting the other workspace. The agent calls this tool again after the configuration is intaken.
3. For comparison: call the same source when there is no workspace.

## Then

- initialize, initialized, manifest and call all happen on the designated device; the device is unchanged before and after the switch, the MCP instance is not reopened, there is no re-handshake and no manifest re-probe (TL-28).
- `_meta.workspace` describes the original workspace before the switch, and the new workspace with its device and directory after the switch; it is null when there is no workspace. It never points at the MCP executing device (TL-28).
- The switch and the call belong to the same run; the tool completes normally (TL-28).

## Glossary

| Term | Meaning |
|---|---|
| fixed-device HTTP MCP | A tool source that explicitly declares device and has that device run the complete HTTP MCP protocol client |
| execution point | The party that actually creates and holds the HTTP MCP connection; omitting device means the engine, otherwise the designated device Runtime |
| workspace change | Takes effect after the product configuration is intaken; the location declaration of an old call is still replayed by the historical journal |
