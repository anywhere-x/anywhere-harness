---
id: device-endpoint-unknown-copy
title: 跨节点复制的写入回执丢失时保留结果未知
proves: [DE-05, DE-06, DV-30, DV-36, EX-04]
edge: [服务接口：跨节点复制已写入但确认丢失, 执行设备环境：两个空间之间 CopyFile 跨节点传输字节]
---

[English](device-endpoint-unknown-copy.md) | 中文

<a id="given"></a>

## 前提

CopyFile 已固定两端真实路径，源文件不超过 16 MiB。文件通过跨节点认证 RPC 通道送达目标。写入可能已在目标完成，调用方没有收到匹配的完成回执。

<a id="when"></a>

## 经过

1. 调用方核对来源 `stat` 的长度和 SHA-256，并验证有界 `read` 的实际长度、EOF 和内容摘要。
2. 目标端收到一次完整 `write`。回执返回途中连接丢失，执行由另一节点接手。
3. 调用方再次读取目标以供用户核对，并观察原工具结局。

<a id="then"></a>

## 应该看到

- 完整文件内容由认证的设备通道交付，提示 MessageBus 只传提示。接手前后合计派发一次（DE-05）。
- 原操作结算为 `sent/unknown`。读取目标只报告当前内容，再次写入须有显式新请求（DE-06、DV-30、EX-04）。
- 来源内容完整且摘要核对通过时，CopyFile 才向固定目标发出原子写入（DV-36）。
