---
id: local-background-process-recovery
title: 本机设备退出时收尾在途命令与已登记后台进程
proves: [BP-03, BP-07, BP-08, EW-05, EX-04]
---

[English](local-background-process-recovery.md) | 中文

<a id="given"></a>

## 前提

两次独立的本机设备执行已开始，分别模拟启动回执缺失和后台进程已登记。

<a id="when"></a>

## 经过

1. 第一次在命令已启动、可信回执尚未返回时终止设备进程。
2. 第二次在后台进程登记已提交后终止设备进程。
3. 两次均由同一个引擎确认旧设备退出并配对替代实例。

<a id="then"></a>

## 应该看到

- 第一次按已发送、结果未知结案，未登记后台进程。
- 第二次在持久目录里结案为丢失，删除活动登记，仅留一次说明退出状态未知的通知，通知的 `reason` 为 `runtime_ended`，`wake=false`。
- 两次命令各只启动一次。

<a id="glossary"></a>

## 术语表

- **可信回执**：经过设备身份及请求配对验证、可以用来确定本次操作结局的响应。
