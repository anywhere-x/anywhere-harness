---
id: device-endpoint-shared-access
title: 两个产品凭各自的引擎身份和同一设备令牌使用 WS 设备
proves: [DE-05, DE-06, DO-02, DV-28, DV-35]
edge: [服务接口：两个产品用不同设备引用访问同一 endpoint]
---

[English](device-endpoint-shared-access.md) | 中文

<a id="given"></a>

## 前提

产品甲和乙都已通过引擎认证。一台反向 WS 设备已在线，两个产品在各自配置中用不同的引用指向它的 endpoint。

<a id="when"></a>

## 经过

1. 甲和乙分别携带有效设备令牌，查询同一设备的能力。
2. 乙保持 endpoint 不变，改用错误的设备令牌查询。
3. 撤销乙当前的产品凭证，乙用原凭证再发请求，甲继续访问。

<a id="then"></a>

## 应该看到

- 两次合法查询到达同一运行实例，设备收到的是各自调用产品的授权上下文。
- 设备不向错误令牌交付能力。乙的旧产品凭证不能再派发，甲仍能使用原连接。
