---
id: rust-windows-sandbox-process-tree
title: Windows 受限 Job 在父进程退出后仍终止后代
proves: [DV-11, DV-19, DV-41]
---

[English](rust-windows-sandbox-process-tree.md) | 中文

<a id="given"></a>

## 前提

Windows 上用一个只允许写临时夹具子目录的真实受限令牌启动命令，目标从创建时就在 Job 中。父进程启动后代后先退出，后代在测试期限内保持运行。

<a id="when"></a>

## 经过

1. 后代尝试在范围外写入，并在范围内写标记证明已启动。
2. 通过仍持有的句柄确认父进程已退出，内核报告 Job 仍有一个活动进程。
3. 通过该 Job 句柄终止并等待整棵树，检查范围外标记和输出流。

<a id="then"></a>

## 应该看到

- 后代继承原写限制；只创建范围内的标记。
- 父进程退出不丢失对后代的所有权；停止后确认 Job 没有活动进程，输出流结束。
