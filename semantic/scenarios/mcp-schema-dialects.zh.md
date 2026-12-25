---
id: mcp-schema-dialects
title: MCP工具模式按声明方言校验，未知方言拒绝准备
proves: [TL-31, TL-07]
edge: [工具与权限：MCP 工具模式声明 Draft 07 方言, 工具与权限：MCP 工具模式声明其他方言或 `$schema` 非法, 工具与权限：模式内嵌套 `$schema` 与根部声明不一致]
---

# MCP工具模式按声明方言校验，未知方言拒绝准备

[English](mcp-schema-dialects.md) | 中文

<a id="given"></a>

## 前提

MCP 生态里两种 JSON Schema 方言都有真实产出：有的服务器省略 `$schema` 或声明 Draft 2020-12，有的（如 TypeScript SDK 默认产出）声明 Draft 07。两种方言对数组元素、引用兄弟关键字和引用容器的语义不同，引擎必须按声明执行，不能猜。

<a id="when"></a>

## 经过

1. 服务器公布的工具模式声明 Draft 07：数组 `items` 写成逐位置的模式数组并用 `additionalItems` 约束其余元素，`$ref` 带兄弟关键字，本地引用放在 `definitions` 容器。模型先交出违反逐位置约束的参数，再交出合法参数。
2. 另一台服务器公布的模式省略 `$schema`，使用 `prefixItems` 与 `$defs`，模型交出合法参数。
3. 服务器公布的模式声明引擎不支持的方言（如 Draft 2019-09），或 `$schema` 不是字符串，或嵌套子模式的 `$schema` 与根部不一致。

<a id="then"></a>

## 应该看到

- Draft 07 模式按它自己的语义校验：逐位置约束和 `additionalItems` 生效，`$ref` 的兄弟关键字不参与校验，`definitions` 里的引用可解析；违规参数在派发前以 `invalid_params` 结束并带参数路径与关键字，服务器只收到合法那次调用，参数原值送达（TL-31）。
- 省略 `$schema` 的模式仍按 Draft 2020-12 校验，`prefixItems` 与 `$defs` 照常工作（TL-31）。
- 不支持的方言、非法 `$schema` 或嵌套声明不一致的工具在读取清单时按 `mcp_invalid_response` 拒绝准备，该工具不进清单，不按缺省方言猜测执行（TL-31、TL-07）。

<a id="glossary"></a>

## 术语表

- **方言**：JSON Schema 标准的一个版本，由模式根部 `$schema` 的 URI 声明；不同版本对同一关键字可能有不同语义。
- **逐位置校验**：Draft 07 中数组 `items` 写成模式数组时，第 n 个元素按第 n 个模式校验，其余元素按 `additionalItems` 校验。