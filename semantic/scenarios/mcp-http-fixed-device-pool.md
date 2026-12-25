---
id: mcp-http-fixed-device-pool
title: The fixed device runs HTTP MCP, and switching workspace does not change the execution point
proves: [TL-28, TL-29, TL-30]
edge: [工具与权限：HTTP MCP 固定隐藏设备且代理切换空间, 工具与权限：固定设备引用未知、离线、凭证无效或宿主拒绝操作, 工具与权限：固定 HTTP MCP 同参数跨授权域、Runtime 或 binding, 工具与权限：固定 HTTP MCP 长请求、取消、失效与跨 run 发现, 执行设备环境：固定设备 HTTP MCP 显式声明隐藏设备]
---

English | [中文](mcp-http-fixed-device-pool.zh.md)

## Given

The configuration declares HTTP MCP `device: desktop`, where `desktop` is a device in devices.list not listed in workspaces. The URL uses that device's loopback. The main agent's current workspace is on another device, and the MCP needs the complete initialize, manifest, call and close lifecycle.

## When

1. After the engine prepares this tool source, the device Runtime connects to the loopback MCP service, performs the protocol handshake and this run's manifest discovery.
2. The agent switches workspace and calls the tool; a subagent of the same session also calls the same source. Another authorisation domain issues a tool call through the same URL.
3. While one call waits for approval, the device Runtime that prepared the call exits. After the approval resumes, try to continue executing.
4. Compare against the configuration omitting device, and against the fixed device being offline or the host explicitly refusing the operation.

## Then

- The protocol lifecycle of the fixed source all happens on the designated device; switching workspace does not change the execution point, and `_meta.workspace` still describes the calling agent's current location (TL-28).
- The same session, real binding, Runtime and authorisation domain, and effective parameters reuse by the pool rule; different binding, Runtime and authorisation domain are isolated, and stateful is additionally isolated by session (TL-29).
- The manifest success or failure record per run/source is not re-probed because the cross-node connection is rebuilt; an active request is not closed because a user ends (TL-29).
- Unknown, offline, host refusal or authorisation failure does not fall back to the engine; the approval resumption fixes the original execution device and source definition and re-verifies the current authorisation (TL-30).
- An HTTP MCP that omits device keeps the engine connecting directly (TL-28).
