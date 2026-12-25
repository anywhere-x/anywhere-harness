---
id: tool-result-preview-when-publication-fails
title: 全文无法保存时保留 MCP 文本预览和原工具结局
proves: [TL-19]
---

[English](tool-result-preview-when-publication-fails.md) | 中文

<a id="given"></a>

## 前提

真实 Rust 引擎经 HTTP 调用 MCP 工具。产品配置了工具结果限额，工具正常返回超过限额的文本。

<a id="when"></a>

## 经过

1. 在没有设备数据根的会话中调用工具。
2. 在绑定 Rust 本机设备的另一会话中再次调用工具。设备数据根下的 `tool-results` 已被一个普通文件占用。
3. 检查模型后续收到的工具消息及持久化结果，并检查设备数据根。

<a id="then"></a>

## 应该看到

- 两次调用都保留工具编号、名称和原结局。模型收到限额内的预览，持久化正文与该预览一致。
- 模型消息与持久化结果都带有 `tool_result_offload_failed` 提醒，均未声明全文已保存。
- 已有文件的内容不变，数据根中没有额外的全文副本。

<a id="glossary"></a>

## 术语表

- **全文预览**：工具文本超出限额后交给模型的有限正文。
