---
id: rust-windows-sandbox-approval
title: Windows 模型命令获批后按冻结的写范围执行
proves: [DV-09, DV-10, DV-41, PM-23, PM-24]
---

[English](rust-windows-sandbox-approval.md) | 中文

<a id="given"></a>

## 前提

Windows 上真实 Rust Engine 和内置 Local Device，合成模型通过公开接口提出命令。配置允许写目录 A 和设备私有临时目录、显式读拒绝 B；规则要求用户批准本次命令。

<a id="when"></a>

## 经过

1. 等待提交的审批记录；核对设备探测所得的能力字段和冻结的写根。
2. 确认没有提前派遣，再批准原命令。
3. 等待真实设备执行、回送模型结果并完成 Run。

<a id="then"></a>

## 应该看到

- 审批依据保留设备声明的完整部分写限制能力，不从操作系统类型补值。
- 写入 A 成功，读取 B 成功，尝试写入 B 被拒绝。获批同一命令不放宽原写范围，模型收到执行结果。
