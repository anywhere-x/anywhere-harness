---
id: device-token-plaintext-accepted
title: 设备声明里 devices.list[].token 的明文被接受
proves: [DO-03]
---

[English](device-token-plaintext-accepted.md) | 中文

<a id="given"></a>

## 前提

现行提交入口（`submit_pending_message`）可用完整声明创建会话。声明包含
`devices: {"list": [{"id", "type", "root", "token"}]}`。

<a id="when"></a>

## 经过

1. 提交一份声明，`devices.list[0].token` 放明文（非 `$secret` 信封）。
2. 提交应答；代理读入该输入并展开有效配置（`open_run`）。
3. 查看已提交的配置与公开读面。

<a id="then"></a>

## 应该看到

- 提交与读入都被拒绝：配置校验层识别 `token` 不是密文信封，按非法声明处理，不落任何行。
- 公开读面与时间线不含 token 明文。

（实测两者均被接受——本场景登记复现，属 Q-0073 的目标行为。）
