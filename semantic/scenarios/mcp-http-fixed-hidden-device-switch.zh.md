---
id: mcp-http-fixed-hidden-device-switch
title: 固定设备运行 HTTP MCP，代理切换工作空间后执行点不变
proves: [TL-28]
edge: [工具与权限：HTTP MCP 固定隐藏设备且代理切换空间, 执行设备环境：固定设备 HTTP MCP 显式声明隐藏设备]
---

[English](mcp-http-fixed-hidden-device-switch.md) | 中文

<a id="given"></a>

## 前提

配置声明 HTTP MCP `device: desktop`，`desktop` 是 devices.list 中未列入 workspaces 的设备。URL 使用该设备的
loopback。工作空间有两处，分别在两台设备上；主代理当前在第一处。MCP 需要完整的 initialize、清单、调用生命周期。

<a id="when"></a>

## 经过

1. 引擎准备该工具源后，设备 Runtime 连接 loopback MCP 服务、执行协议握手与本 run 清单发现。
2. 产品在同一 run 中提交配置，选中另一处工作空间。代理在配置读入后再调用该工具。
3. 对照：没有工作空间时调用同一来源。

<a id="then"></a>

## 应该看到

- initialize、initialized、清单、调用全部发生在指定设备；切换前后设备不变，不重开 MCP 实例，不重握手，不重探清单（TL-28）。
- `_meta.workspace` 在切换前描述原工作空间，切换后描述新工作空间及其设备与目录；没有工作空间时为 null。它从不指向 MCP 执行设备（TL-28）。
- 切换与调用属于同一 run；工具正常完成（TL-28）。

<a id="glossary"></a>

## 术语表

| 术语 | 含义 |
|---|---|
| 固定设备 HTTP MCP | 明确声明 device、由该设备运行完整 HTTP MCP 协议客户端的工具源 |
| 执行点 | 实际创建并持有 HTTP MCP 连接的一方；省略 device 为引擎，否则为指定设备 Runtime |
| 工作空间变更 | 产品配置读入后生效，旧调用的位置声明仍按历史流水重放 |
