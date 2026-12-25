---
id: sdk-agent-edges
title: 代理停止与会话输入的边界
proves: [SK-03, SK-05]
edge: [服务接口：提交输入到未知会话或其他产品的会话, 服务接口：停止已结束的主代理 Run, 服务接口：停止不存在或属于其他产品的会话]
---

# 代理停止与会话输入的边界

[English](sdk-agent-edges.md) | 中文

<a id="given"></a>

## 前提

用一个真实引擎进程加脚本化模型服务复现。产品后端调服务接口给主代理
`m` 发消息、下停止。

<a id="when"></a>

## 经过

1. 提交输入到不存在的会话，返回 `SESSION_NOT_FOUND`（SK-03）。
2. 停止观察到的主代理 Run，收到原编号和 `accepted`。会话开始下一次 Run 后，重试原编号，收到 `not_active`（SK-05）。
3. 其他产品提交同一个停止请求，收到 `SESSION_NOT_FOUND`（SK-05）。

<a id="then"></a>

## 应该看到

- 已结案的 Run 只有一份终态。重试停止保留当前 Run 的执行权（SK-05）。
- 产品只能停止自己的会话（SK-05）。

<a id="glossary"></a>

## 术语表

- **Run**：会话内从启动到终态的一次执行。
