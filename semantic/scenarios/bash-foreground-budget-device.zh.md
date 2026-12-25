---
id: bash-foreground-budget-device
title: 运行设备按前台预算交回结果并管理同一进程组
proves: [DV-18, DV-19]
edge: [执行设备环境：`exec_shell` 声明了 `background_on_budget` 且预算内退出, 执行设备环境：`exec_shell` 声明了 `background_on_budget` 且到预算仍在跑, 执行设备环境：转到后台的命令里再起了子进程，然后停止]
---

# 运行设备按前台预算交回结果并管理同一进程组

[English](bash-foreground-budget-device.md) | 中文

<a id="given"></a>

## 前提

使用真实 POSIX 运行设备。通过其私有连接发送请求，显式声明 `background_on_budget: true`。

<a id="when"></a>

## 经过

1. 执行一条预算内就能退出的命令。
2. 执行一条先记录自身 PID 并输出文字、再等待释放信号的命令。预算到期得到进程编号和日志路径。释放后，命令从原位置继续，记录 PID 并产出剩余输出。
3. 另一次调用派生一个同组子进程。该命令到预算转后台后，按设备交回的进程编号停止。

<a id="then"></a>

## 应该看到

- 预算内退出交回退出码、输出、截断声明及 `backgrounded: false`，没有进程编号或落盘日志。
- 到预算交回 `backgrounded: true`、`reason: budget`、进程编号、日志路径和限定长度的输出。设备没有报超时。转后台前后的 PID 相同，原沙箱持续生效，后续日志接在已有输出之后。
- 转后台的进程是独立会话和进程组的组长。停止成功后整组及子进程都已退出，设备仍能继续响应请求。

<a id="glossary"></a>

## 术语表

- **进程组**：操作系统把组长和子进程归到同一组，设备可以对仍归自己管理的整组发送停止信号。
