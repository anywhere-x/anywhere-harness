---
id: session-resource-locators
title: 会话按资源定位符选取工作目录与系统资源
proves: [DV-49, SW-01, TL-28, TL-34]
---

# 会话按资源定位符选取工作目录与系统资源

[English](session-resource-locators.md) | 中文

<a id="given"></a>

## 前提

产品为会话声明开发设备、工作空间、技能、STDIO MCP 和 HTTP MCP。

<a id="when"></a>

## 经过

1. 产品用 `file://` 声明工作根和技能来源，用下载地址声明 STDIO MCP 程序包。
2. 产品另行提交有旧分字段、未知协议或不匹配传输方式的配置。
3. 产品使用 `url` 和连接设备声明 HTTP MCP，另发送省略连接设备的声明。

<a id="then"></a>

## 应该看到

- 合法的工作根和资源来源可以随配置受理，旧分字段和不支持的协议由提交契约拒绝。
- HTTP MCP 的服务地址和连接设备独立表达，省略连接设备时没有设备引用。

<a id="glossary"></a>

## 术语表

- **资源定位符**：声明资源所在位置的 URI。
