---
id: device-probe-shell-declaration
title: 探活原样呈现设备声明的命令解释程序
proves: [DV-02, DV-21, DO-05, DO-09]
edge: [执行设备环境：探活一台有 shell 能力的设备, 执行设备环境：探活一台没有 shell 能力的设备]
---

[English](device-probe-shell-declaration.md) | 中文

<a id="given"></a>

## 前提

产品分别持有一台有可用 Shell 的设备定义，以及一台明确报告 Shell 不可用的 HTTP 设备定义。

<a id="when"></a>

## 经过

1. 分别通过产品设备探活入口查询能力和系统信息。
2. 对没有可用 Shell 的设备请求执行命令。

<a id="then"></a>

## 应该看到

- 有能力的设备返回实际解释程序，例如 /bin/sh；无能力设备的 shell 原样为空串，其余系统信息仍正常返回。
- 无能力设备的命令请求以 DEVICE_UNSUPPORTED 拒绝，不向设备发送执行请求。

<a id="glossary"></a>

## 术语表

- **系统信息**：设备自己报告的操作系统、架构和命令解释程序。
