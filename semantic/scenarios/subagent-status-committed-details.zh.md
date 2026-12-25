---
id: subagent-status-committed-details
title: 主代理从已提交视图读完子代理的工作记录
proves: [BL-26, BL-28, V-26]
---

[English](subagent-status-committed-details.md) | 中文

<a id="given"></a>

## 前提

主代理拥有一个正在工作的子代理。子代理提交长报告、工具参数和工具结果。工具结果声明了 Read 的字节范围。

<a id="when"></a>

## 经过

1. 主代理在常规观察无法读取流水时查子代理摘要和历史。
2. 主代理按记录编号展开工具条目。

<a id="then"></a>

## 应该看到

- 摘要和历史返回同一执行的已提交工作记录。
- 单条详情保留完整的工具参数和结果正文，并回显 Read 的已声明字节范围。
- 查询过程始终使用已提交视图。

<a id="glossary"></a>

## 术语表

- **已提交视图**：与流水在同一事务中维护的可读取结果。
