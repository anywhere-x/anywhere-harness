---
id: initial-tool-allowlist
title: 首次装配保持配置声明的内置工具白名单
proves: [CF-01, TL-05, R-08]
---

[English](initial-tool-allowlist.md) | 中文

<a id="given"></a>

## 前提

请求配置只允许内置工具 `Read`。装配层按代理角色和白名单构造完整的初始工具清单，并将该清单随首份 StepAssembly 交给 Runtime。

<a id="when"></a>

## 经过

1. 用正式清单构造函数按 `tools=[Read]` 生成初始清单。
2. 创建 Runtime，读取模型将使用的工具清单。

<a id="then"></a>

## 应该看到

- 首次清单恰好包含 `Read`，不会重新补入 `Write`、`Bash`、编排工具或其他未允许工具。
- 装配层交出的清单是当前配置的权威结果；Runtime 安装该清单，不再次按默认工具族扩大它。
- 固定参数直接构造 Runtime 的既有测试注入方式不影响正式装配清单。

<a id="glossary"></a>

## 术语表

- **白名单**：请求配置明确允许的内置工具名集合。
- **初始清单**：执行开始时装配层交给 Runtime 的工具集合。
