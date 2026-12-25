---
id: mcp-model-device-selection
title: 模型区分 MCP 工具类型并为 STDIO 调用指定设备
proves: [TL-28, TL-32, DV-24]
edge: []
---

[English](mcp-model-device-selection.md) | 中文

<a id="given"></a>

## 前提

产品配置一个由引擎连接的 HTTP MCP、一个由固定设备连接的 HTTP MCP，以及一个 STDIO MCP。代理的当前工作空间在设备 A。设备 B 另有一个可用工作空间。

<a id="when"></a>

## 经过

1. 读取模型的工具说明和参数模式，调用两种 HTTP MCP。
2. 先省略 STDIO MCP 顶层的 `$device_id`，再填入未知编号，最后选择设备 B 并在同一层提供上游业务参数。读取模型结果、设备侧调用记录和代理当前位置。
3. 分别加载预声明和动态发现的 STDIO 清单，其中一个工具声明了同名顶层参数 `$device_id`。

<a id="then"></a>

## 应该看到

- 两种 HTTP MCP 的原说明都只附加 `[HTTP MCP]` 类型标记。模型按上游模式传参，连接地点由配置确定。
- STDIO MCP 在原业务参数所在的顶层要求 `$device_id`。模型和 Context 中的工具声明均不列出设备编号。漏填或指定未知设备时在派发前拒绝。指定 B 后，设备 B 上的 MCP 服务收到原业务参数并运行程序。会话仍位于 A。
- 同名冲突使整个 STDIO 工具源装载失败，诊断指出 `$device_id` 与引擎保留参数冲突。

<a id="glossary"></a>

## 术语表

- **连接地点**：实际连接 HTTP MCP 服务的引擎或设备。
- **运行设备**：实际运行 STDIO MCP 程序的设备，由本次调用指定。
