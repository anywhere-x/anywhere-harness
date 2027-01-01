---
id: terminal-runtime-ended
title: Runtime 实例已结束的终端由设备事实来了结，而不是被拒绝
proves: [DV-28, DV-30, DV-53]
edge: [执行设备环境：terminal.status 带成对 original_* 且原 Runtime 实例不是当前实例]
---

[English](terminal-runtime-ended.md) | 中文

<a id="given"></a>

## 前提

调用方在某台设备上开过一个交互终端，并把终端编号、稳定设备编号和开出它的那个 Runtime 实例编号一起保存。
此后设备进程重启，当前受理的 Runtime 实例已经是另一个，旧终端句柄已不在内存里。调用方持有同一稳定设备的
当前凭证。

<a id="when"></a>

## 经过

1. 调用方带成对的 `original_device_id` 与 `original_runtime_instance_id` 询问 `terminal.status`。
2. 调用方再分别以当前受理的原实例、不成对的成员、非法成员，以及指向另一台稳定设备重复该请求。
3. 同一请求在不带当前凭证时发出，并由从未开出该终端的调用方发出。

<a id="then"></a>

## 应该看到

- 第一个请求交回 `state=lost`、`reason=runtime_ended`，原样带请求给出的原终端编号、原稳定设备编号和原
  Runtime 实例编号；不回 `RUNTIME_INSTANCE_MISMATCH`，私有 Local 通道与 HTTP 的应答一致。
- 原实例就是受理实例的请求，按该终端的普通状态查询作答；不成对或非法成员按无效参数拒绝；另一台稳定设备
  被拒绝，不产生事实。
- 不带当前凭证，或来自另一个调用方时，不泄露该终端的任何信息，也不产生事实。
- 该事实不带退出码，也不对操作系统子进程作任何断言；受理实例不接受对旧句柄的输入、输出或关闭。

<a id="glossary"></a>

## 术语表

- **Runtime 实例**：设备进程的一次运行；重启产生新的实例编号，旧句柄随之失效。
- **设备事实**：设备在核对当前凭证与归属之后明确陈述的应答，与之相对的是需要调用方自行解读的拒绝。
