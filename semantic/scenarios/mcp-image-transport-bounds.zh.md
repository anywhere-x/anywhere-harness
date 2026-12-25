---
id: mcp-image-transport-bounds
title: MCP 图片达到字节上限仍能通过实际传输
proves: [TL-27]
---

# MCP 图片达到字节上限仍能通过实际传输

[English](mcp-image-transport-bounds.md) | 中文

<a id="given"></a>

## 前提

代理可以直连 HTTP MCP，也可以通过固定的反向 WS 设备调用 MCP。当前工作空间引用了可写媒体文件的设备。当前模型支持图片。

<a id="when"></a>

## 经过

1. 直连 HTTP MCP 返回一张 20 MiB 图片。固定设备上的 MCP 返回 20 MiB、20 MiB 和 10 MiB 三张图片。
2. 固定设备上的 MCP 分别返回单张超限一字节和总量超限一字节的批次。
3. 再次调用固定设备上的 MCP。在返回合法批次前撤回当前 Run 的执行权。

<a id="then"></a>

## 应该看到

- 合法图片按原顺序写入工作空间引用设备的媒体目录。附件引用声明实际大小。模型下一轮收到的图片字节和设备文件一致。
- 两种超限结果均以 `mcp_invalid_result` 结案，初次图片写入也没有发生。
- 撤权后的合法批次没有媒体写入和成功工具结果。

<a id="glossary"></a>

## 术语表

- **固定设备**：HTTP MCP 声明所引用的实际调用设备。
- **反向 WS**：设备主动和引擎建立的 WebSocket 连接。
- **附件引用**：工具结果中指向媒体文件的设备、路径和大小等信息。
