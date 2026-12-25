---
id: mcp-protocol-edges
title: MCP 调用的四种失败：超时不重试、resources 分页失败同等、uri 越枚举拒绝、prompts 展开失败
proves: [TL-09, TL-11, TL-12]
edge: [工具与权限：调用中途连不上服务器或超时, 工具与权限：服务器声明 resources，清单却拿不到（分页失败）, 工具与权限：resource_read 给的 uri 不在清单里, 工具与权限：prompts/get 展开失败]
---

# MCP 调用的四种失败：超时不重试、resources 分页失败同等、uri 越枚举拒绝、prompts 展开失败

[English](mcp-protocol-edges.md) | 中文

<a id="given"></a>

## 前提

用一个真实引擎进程加脚本化模型服务复现。一个声明了 resources
与 prompts 的 MCP 服务器。

<a id="when"></a>

## 经过

1. 调用中途连不上服务器或超时：这次调用失败并带原因，不重试（TL-09）。
2. 服务器声明了 resources，清单却拿不到（分页失败）：与工具清单拉取
   失败同等——那个源的准备失败记在 `tools.resolved`，模型从下一个步边界的环境提醒得知（TL-11、CF-19）。
3. `resource_read` 给的 uri 不在清单里：参数校验在 schema 层按枚举拒绝
   （TL-11）——模型点不出清单外的东西。
4. `prompts/get` 展开失败：这次调用失败并带原因；模板不进清单或保持
   原样（TL-12）。

<a id="then"></a>

## 应该看到

- 三类失败都以"本次调用失败并带原因"收口，不吞、不重试成两倍副作用
  （TL-09、TL-11、TL-12）。
- 清单是资源与模板的唯一合法域（TL-11）。

<a id="glossary"></a>

## 术语表

- **resources / prompts**：MCP 服务器暴露的只读资源与消息模板两类东西。
