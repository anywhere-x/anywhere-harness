---
id: http-session-mutations-require-principal
title: 无认证的 HTTP 请求不能改变有认证创建者的会话
proves: [DI-03]
edge: [服务接口：无认证的 HTTP 请求修改会话]
---

[English](http-session-mutations-require-principal.md) | 中文

<a id="given"></a>

## 前提

产品通过真实 HTTP 入口以认证身份创建一个会话。存储已记录该会话的创建者。

<a id="when"></a>

## 经过

1. 通过 HTTP 发送未带认证的请求，分别尝试向会话发送消息、重试原创建请求、从该会话分叉。
2. 核对会话的收件箱与持久流水。

<a id="then"></a>

## 应该看到

- 三次请求都以 401 `UNAUTHORIZED` 拒绝。
- 消息不进入收件箱，不生成任何新流水，原创建事实保持不变。

<a id="glossary"></a>

## 术语表

- **认证创建者**：创建会话时持久声明的产品身份。
