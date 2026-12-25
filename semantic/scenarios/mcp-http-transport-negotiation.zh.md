---
id: mcp-http-transport-negotiation
title: 旧版 HTTP+SSE 端点自动降级建连，失败不误伤
proves: [TL-33, TL-26, TL-25]
edge: [工具与权限：HTTP MCP 端点只支持旧版 HTTP+SSE 传输]
---

# 旧版 HTTP+SSE 端点自动降级建连，失败不误伤

[English](mcp-http-transport-negotiation.md) | 中文

<a id="given"></a>

## 前提

一个真实引擎进程，配置若干 `transport: http` 的 MCP 工具源。夹具服务器可以分别扮演：只支持旧版
HTTP+SSE 的服务（GET 建流、`endpoint` 事件给消息端点、POST 收 JSON-RPC、响应走事件流），
以及按需返回 401、404、405、415、500、连接重置或长时间不回应的 Streamable 服务。
配置 URL 与消息端点分别演示绝对地址和相对路径两种写法。

<a id="when"></a>

## 经过

1. 配置一个只支持旧版 HTTP+SSE 的源并发起执行：Streamable initialize 得到 404，随后引擎在同一执行点
   降级——GET 建立事件流、解析首条 `endpoint` 事件、把 initialize POST 到消息端点，完成握手并取回工具清单。
2. 用消息端点为绝对地址的配置重跑一遍；再让降级后的连接完成一次工具调用，随后静默事件流 120 秒以上。
3. 依次把 Streamable 服务的回应换成 401、500、连接重置、initialize 长时间不回应，各配置为独立的源并发起执行。
4. 让一个已按旧版传输建连的源在调用过程中断开事件流；再让另一个已建连源的消息端点对后续 POST 回 404。

<a id="then"></a>

## 应该看到

- 步骤 1 的源准备成功：清单来自事件流上的响应，`tools.resolved` 与模型可见工具与 Streamable 源无差别；
   夹具只收到过一次 Streamable initialize（404）和一次降级建连，没有第三次尝试。
- 消息端点两种写法解析到同一地址；降级连接在协议请求起止续期空闲租约，静默超过完整空闲期后回收，
   之后的新获取重新从 Streamable HTTP 开始协商，而不是沿用旧版传输。
- 步骤 3 各源按原错误收口：401 为认证失败、500 与连接失败为不可达、无回应为超时；任何一种都不发起
   降级尝试，也不改写错误码。
- 步骤 4 断流与端点 404 都使连接按 TL-26 失效移除，当次调用以原失败结束不重放；之后显式的新调用
   重新建连，仍从 Streamable HTTP 开始。

<a id="glossary"></a>

## 术语表

- **降级**：Streamable initialize 收到 404/405/415 后改用旧版 HTTP+SSE 建连的一次性尝试。
- **消息端点**：旧版传输 `endpoint` 事件返回的 POST 地址，相对路径按配置 URL 解析。
