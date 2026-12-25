---
id: sse-concurrent-http-admission
title: 两百条活动事件流与两百条普通 HTTP 连接同时工作
proves: [EW-01]
---

[English](sse-concurrent-http-admission.md) | 中文

<a id="given"></a>

## 前提

单个引擎节点对外提供 HTTP 服务。产品已打开两百条事件流并收到首屏。

<a id="when"></a>

## 经过

产品通过两百条独立的 HTTP 连接发起普通请求。每条连接在请求应答期间维持，所有事件流也保持打开。

<a id="then"></a>

## 应该看到

- 两百条普通连接上的请求均收到成功应答，连接无需等待其他普通连接或事件流关闭。
- 请求应答后，原有事件流仍然连接。
