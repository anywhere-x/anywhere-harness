---
id: mcp-http-fixed-device-pool
title: 固定设备运行 HTTP MCP，切换工作空间不改变执行点
proves: [TL-28, TL-29, TL-30]
edge: [工具与权限：HTTP MCP 固定隐藏设备且代理切换空间, 工具与权限：固定设备引用未知、离线、凭证无效或宿主拒绝操作, 工具与权限：固定 HTTP MCP 同参数跨授权域、Runtime 或 binding, 工具与权限：固定 HTTP MCP 长请求、取消、失效与跨 run 发现, 执行设备环境：固定设备 HTTP MCP 显式声明隐藏设备]
---

[English](mcp-http-fixed-device-pool.md) | 中文

<a id="given"></a>

## 前提

配置声明 HTTP MCP `device: desktop`，`desktop` 是 devices.list 中未列入 workspaces 的设备。URL 使用该设备的 loopback。主代理当前工作空间在另一台设备，MCP 需要完整的 initialize、清单、调用和关闭生命周期。

<a id="when"></a>

## 经过

1. 引擎准备该工具源后，设备 Runtime 连接 loopback MCP 服务、执行协议握手与本 run 清单发现。
2. 代理切换工作空间并调用工具；同一会话子代理也调用相同源。另一授权域通过相同 URL 发起工具调用。
3. 一次调用等待审批期间，已准备调用的设备 Runtime 退出。审批恢复后尝试继续执行。
4. 对照配置省略 device，以及固定设备离线或宿主明确拒绝操作的情况。

<a id="then"></a>

## 应该看到

- 固定来源的协议生命周期全部发生在指定设备，空间切换不改变执行点，`_meta.workspace` 仍描述调用代理当前位置（TL-28）。
- 同一 session、真实 binding、Runtime 与授权域、有效参数按池规则复用；不同 binding、Runtime、授权域隔离，stateful 另按 session 隔离（TL-29）。
- 每 run/source 的清单成功或失败记录不因跨节点连接重建而重探；active 请求不因使用方结束被关闭（TL-29）。
- 未知、离线、宿主拒绝或授权失败不回退引擎；审批恢复固定原执行设备与来源定义并重新验证当前授权（TL-30）。
- 省略 device 的 HTTP MCP 保持引擎直连（TL-28）。
