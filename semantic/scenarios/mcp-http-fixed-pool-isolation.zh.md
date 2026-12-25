---
id: mcp-http-fixed-pool-isolation
title: 固定设备 HTTP MCP 连接池按 binding、Runtime 与授权域隔离
proves: [TL-29]
edge: [工具与权限：固定 HTTP MCP 同参数跨授权域、Runtime 或 binding]
---

[English](mcp-http-fixed-pool-isolation.md) | 中文

<a id="given"></a>

## 前提

配置声明 HTTP MCP 固定在一台隐藏的运行设备上，URL、headers、timeout 与 stateful 相同。设备 Runtime 持有一个连接池，
每次 `mcp.open` 都带着设备从已验证凭据与声明范围派生出的授权域。

<a id="when"></a>

## 经过

1. 同一 binding、同一 Runtime 下，两个 run 依次以无状态方式打开同一来源。
2. 另一台设备以相同 URL 打开同一来源；同一设备的有状态来源由两个会话分别打开。
3. 设备以两种合法的声明范围初始化，两者只差一个普通文件操作；各自派生的授权域接到同一个连接池打开同一 URL，
   并用其中一个域的句柄在另一个域里发送调用。
4. 同一设备 Runtime 重连并更换实例后，再以相同 URL 打开同一来源。

<a id="then"></a>

## 应该看到

- 同一 binding、同一授权域的无状态来源跨 run 复用同一实例（TL-29）。
- 不同 binding 隔离；有状态来源另按会话隔离，且不借用无状态连接（TL-29）。
- 声明范围不同即授权域不同：相同 URL 在不同授权域下得到不同实例，同一授权域仍复用；一个域的句柄在另一个域里不可达，
  按实例不存在拒绝且不执行；授权域不进入流水（TL-29）。
- Runtime 实例更换后不再共用之前的协议会话（TL-29）。

<a id="glossary"></a>

## 术语表

| 术语 | 含义 |
|---|---|
| 固定设备 HTTP MCP | 明确声明 device、由该设备运行完整 HTTP MCP 协议客户端的工具源 |
| 授权域 | 设备从已验证凭据主体与声明范围派生出的标识；域不同就不能共用同一条 MCP 连接 |
| 设备 binding | 引擎为一条设备连接登记的真实路由，与显示用的设备引用不同 |
| 声明范围 | 可信宿主在初始化设备时声明的操作集合与开关；它不是请求输入 |
