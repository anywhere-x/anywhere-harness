---
id: http-device-expected-id
title: HTTPS 证书正确时仍核对用户确认的设备编号
proves: [DV-40]
edge: [执行设备环境：HTTP 设备 TLS 有效但稳定设备编号不符]
---

[English](http-device-expected-id.md) | 中文

<a id="given"></a>

## 前提

产品已由用户确认远端设备的稳定编号。HTTPS 服务器持有引擎信任的有效证书。

<a id="when"></a>

## 经过

1. 在直接设备调用和 Agent 会话中提交这个稳定编号。HTTPS 服务器的匿名发现返回另一个设备编号。
2. 保持同一设备地址、证书和凭据，改用与匿名发现匹配的声明。

<a id="then"></a>

## 应该看到

- 编号不一致时只收到匿名身份探测。设备令牌、能力查询和实际操作均未发送，实际操作保持 `not_sent/not_executed`。
- 编号一致时通过认证能力查询取得运行事实，再发送实际操作。稳定设备编号的变更生效时不复用旧身份事实。
