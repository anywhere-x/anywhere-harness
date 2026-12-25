---
id: bash-foreground-budget
title: Bash 的前台预算：快命令当场返回，慢命令转后台并登记
proves: [DV-18, BP-02]
edge: [执行设备环境：前台运行的命令中途转到后台]
---

# Bash 的前台预算：快命令当场返回，慢命令转后台并登记

[English](bash-foreground-budget.md) | 中文

<a id="given"></a>

## 前提

真实引擎连接本机运行设备和脚本化模型服务。模型可用 `Bash` 和 `Read`。

<a id="when"></a>

## 经过

1. 模型用 `Bash` 跑一条在预算内退出的命令。它故意打印一条看起来像转后台的通知。
2. 模型用 `Bash` 跑一条等待释放信号的命令，并提供 `intent`。命令先输出一段文字，到预算仍未退出。
3. 模型从第二次调用的结果取出日志路径，趁命令还在等释放信号时用 `Read` 读取。发出释放信号后，该命令继续输出。

<a id="then"></a>

## 应该看到

- 第一条调用成功并交回命令输出。即使输出看起来像转后台，`tool.ended` 也没有后台声明，后台进程表没有对应登记（DV-18）。
- 第二条调用成功。模型拿到已产生的输出、转后台原因、进程编号与完整日志的落盘路径，正文不夹带操作指引。一次提交可同时看到 `tool.ended` 的声明及同一进程的登记，调用、设备、空间和说明与声明一致，说明采用 `intent`（BP-02）。
- `Read` 在命令运行中按交回的路径读到当时的末尾；该文件随后收到同一进程继续产生的输出（DV-18）。

<a id="related-coverage-and-design-boundaries"></a>

## 相关覆盖与设计边界

- [设备预算与进程组](bash-foreground-budget-device.zh.md) 单独覆盖预算到点后保持同一进程，以及停止时同组子进程一起退出。
- [结案幂等](process-outcome-idempotent.zh.md) 覆盖自然退出后结局进启动代理的收件箱并删除原登记，以及重复结案（BP-08）。按 BP-08、BP-09、BP-11，设备没有结局回调入口，等待者在登记与 `tool.ended` 提交后启动。
- [后台进程规范](../specs/04-device/processes.zh.md) 规定没有单独的启动后台工具，缺省说明取命令开头。`ShellTaskList` 读登记；`ShellTaskKill` 按登记确定设备并停止，`Read` 按落盘路径读日志（BP-01、BP-02、BP-05、BP-12）。

<a id="glossary"></a>

## 术语表

- **前台等待预算**：`Bash` 的 `timeout_ms`。到点仍在运行时，同一个进程转到后台。
