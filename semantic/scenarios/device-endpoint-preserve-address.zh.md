---
id: device-endpoint-preserve-address
title: 恢复 WS 连接时不能改写已有地址
proves: [DE-02, DE-04]
edge: [服务接口：重连确认返回不同的 endpoint]
---

[English](device-endpoint-preserve-address.md) | 中文

<a id="given"></a>

## 前提

设备已取得引擎分配的 endpoint。产品保存它供业务使用。网络中断或执行端重启后，原地址仍然指向该设备。

<a id="when"></a>

## 经过

1. 在同一运行实例上断开再连接，检查连接层带回原地址。
2. 再用已保存的地址启动新实例。分别让引擎在这两种重连中确认另一个格式合法的地址。
3. 重新用原地址建立连接，引擎确认原地址。

<a id="then"></a>

## 应该看到

- 地址不符时连接层明确报告协议错误，不交付新地址、不接受操作、不退回首次注册。
- 恢复原地址可以正常连接，新实例和新连接代次不要求地址改变。
