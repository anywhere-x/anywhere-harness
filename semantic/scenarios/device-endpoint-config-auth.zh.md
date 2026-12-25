---
id: device-endpoint-config-auth
title: 局部设备引用配置反向通道，在线不替代操作授权
proves: [DE-01, DE-02, DV-35]
edge: [执行设备环境：配置局部设备引用与 WS endpoint 混用, 服务接口：首次连接并发或确认响应丢失, 服务接口：hello 非法、冒用 endpoint 或通道超过限额]
---

[English](device-endpoint-config-auth.md) | 中文

<a id="given"></a>

## 前提

产品为两个独立配置声明相同显示用设备引用 `desktop`，分别连接目标引擎服务中的桌面设备。宿主保存合法设备的 endpoint，并为每条设备操作单独配置设备授权。产品不把 endpoint 或密钥放进模型上下文。

<a id="when"></a>

## 经过

1. 两个配置分别装载；同一配置内部设备引用重复，或 ws 缺 endpoint/token、混入 base_url 时被拒绝。
2. 首次 hello 因合法连接并发到达；宿主在认证后保存连接得到的 endpoint，再按原 endpoint 重连。
3. 一台未绑定到该产品与稳定设备的 Runtime 尝试使用该 endpoint；另一个已连接设备发送缺设备授权或错误授权的操作。

<a id="then"></a>

## 应该看到

- 不同配置可以复用局部引用 `desktop`，但其设备连接身份按 endpoint 及稳定设备事实各自隔离（DV-35、DE-02）。
- 同一 `(product_id, device_id)` 只取得一个稳定 endpoint；新绑定来自正常产品 JWT 认证，不新增 JWT 身份 claim（DE-01、DE-02）。
- 冒用绑定不能重绑 endpoint；endpoint 不授权操作，操作授权失败时设备不执行（DE-02、DV-28）。
- endpoint、产品 JWT 与设备授权材料不进入 URI、日志或模型可见配置字段（DE-01、DV-35）。
