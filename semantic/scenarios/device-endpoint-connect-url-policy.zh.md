---
id: device-endpoint-connect-url-policy
title: 非回环明文反向连接需要宿主明确允许
proves: [DE-01]
edge: [服务接口：反向连接 URL 为非回环明文或含禁止成分]
---

[English](device-endpoint-connect-url-policy.md) | 中文

<a id="given"></a>

## 前提

产品宿主可创建自管设备，也可为自己管理的设备 Runtime 建立桥接。目标引擎的 URL 可以带部署前缀。

<a id="when"></a>

## 经过

1. 宿主为两种接入方式分别提交规范的 `wss://`、回环 `ws://` 和非回环 `ws://` 连接 URL，省略明文配置或传 `false`。
2. 宿主为同一个非回环 `ws://` 显式选择明文传输。
3. 宿主选择明文传输后提交错误的协议或路由，以及含 URI 凭据、查询串或片段的连接 URL。

<a id="then"></a>

## 应该看到

- 默认接受 `wss://` 和回环 `ws://`，拒绝非回环 `ws://`。
- 两种接入方式都接受已明确选择明文传输、路由正确的非回环 `ws://`，可带部署前缀。
- 两种接入方式都拒绝含有禁止成分的 URL，即使宿主明确选择了明文传输。
