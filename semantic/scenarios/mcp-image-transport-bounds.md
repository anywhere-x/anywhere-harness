---
id: mcp-image-transport-bounds
title: An MCP image at the byte limit still passes through the real transport
proves: [TL-27]
---

# An MCP image at the byte limit still passes through the real transport

English | [中文](mcp-image-transport-bounds.zh.md)

## Given

The agent can connect to HTTP MCP directly, and can also call MCP through a fixed reverse-WS device. The current workspace references a device that can write media files. The current model supports images.

## When

1. Direct HTTP MCP returns one 20 MiB image. MCP on the fixed device returns three images of 20 MiB, 20 MiB and 10 MiB.
2. MCP on the fixed device returns a batch exceeding the single-image limit by one byte, and a batch exceeding the total limit by one byte, respectively.
3. Call MCP on the fixed device again. Before the legal batch is returned, revoke the execution right of the current run.

## Then

- Legal images are written in the original order into the media directory of the workspace-referenced device. The attachment references declare the actual size. The image bytes the model receives in the next round are identical to the device files.
- Both over-limit results are closed out as `mcp_invalid_result`, and not even the first image write happened.
- The legal batch after the revocation has no media write and no successful tool result.

## Glossary

- **Fixed device** means the actual calling device referenced by the HTTP MCP declaration.
- **Reverse WS** means a WebSocket connection the device actively establishes with the engine.
- **Attachment reference** means the device, path, size and other information in a tool result that points at a media file.
