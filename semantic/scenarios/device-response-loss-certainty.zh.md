---
id: device-response-loss-certainty
title: 设备可能执行后的响应丢失按未知汇报
proves: [DV-30, EX-04, DC-01]
edge: [执行设备环境：设备已经执行但响应丢失]
---

[English](device-response-loss-certainty.md) | 中文

<a id="given"></a>

## 前提

设备不提供执行去重、请求账本或请求状态恢复接口。引擎只能依据发送方声明的阶段和可信设备响应确认结果。

<a id="when"></a>

## 经过

1. 一次请求在连接建立前失败，或在本地请求体校验、执行前能力探测和参数准备阶段失败；发送方明确声明原操作未发送。
2. 另一次请求到达设备并产生副作用，但设备返回结果前连接断开。
3. 引擎把错误交给工具结果、历史工具卡和产品；SDK 同时接收网络失败或设备错误。

<a id="then"></a>

## 应该看到

- 未发送的原操作声明 `dispatch_stage=not_sent`、`result_certainty=not_executed`；不能根据异常正文认定发送阶段。
- 已发送但没有可信响应的原操作声明 `dispatch_stage=sent`、`result_certainty=unknown`，保留 `DEVICE_UNREACHABLE` 等原连接错误身份。
- 工具记录 `outcome=interrupted`、`interruption=unknown`，模型结果为 unknown；工具卡和产品保留结构化错误，不伪造后台登记。
- 引擎与 SDK 不自动重发；提示可能已执行、先核查设备。SDK 不因请求编号或 HTTP 5xx 宣称安全重发，只有请求生产方显式声明重发安全才可标为可重发。
