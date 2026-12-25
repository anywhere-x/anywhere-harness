---
id: mcp-pool-stateful-config
title: HTTP 缺省无状态与 STDIO 固定有状态
proves: [TL-21]
edge: [工具与权限：HTTP stateful 缺省、非法值与 STDIO false]
---

[English](mcp-pool-stateful-config.md) | 中文

<a id="given"></a>

## 前提

产品提供 HTTP 或 STDIO MCP 声明，配置可以经正常请求装载，也可以直接交给工具源。

<a id="when"></a>

## 经过

1. 分别省略 HTTP 的 stateful、显式给 false 与 true，并省略 STDIO 的 stateful 或显式给 true。
2. 再分别给 stateful 字符串、数字、null，或给 STDIO false。
3. 通过正常请求和直接构建工具源两条入口重复上述操作。

<a id="then"></a>

## 应该看到

- 两条入口使用同一缺省规则：HTTP 省略等同 false，STDIO 省略等同 true。
- HTTP 的 true/false 与 STDIO 的 true 均可用；非法类型和 STDIO false 在配置校验阶段明确拒绝，不产生连接或进程。
