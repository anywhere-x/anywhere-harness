---
id: tool-result-preview-when-publication-fails
title: When the full text cannot be saved, the MCP text preview and the original tool outcome are kept
proves: [TL-19]
---

English | [中文](tool-result-preview-when-publication-fails.zh.md)

## Given

A real Rust engine calls an MCP tool over HTTP. The product has configured a tool result limit, and the tool normally returns text exceeding the limit.

## When

1. Call the tool in a session without a device data root.
2. Call the tool again in another session bound to the Rust local device. `tool-results` under the device data root is already occupied by an ordinary file.
3. Check the tool message the model receives afterwards and the persisted result, and check the device data root.

## Then

- Both calls keep the tool id, name and original outcome. The model receives the preview within the limit, and the persisted body is identical to that preview.
- Both the model message and the persisted result carry a `tool_result_offload_failed` reminder, and neither declares that the full text has been saved.
- The content of the existing file is unchanged, and there is no extra full-text copy under the data root.

## Glossary

- **Full-text preview** means the limited body handed to the model after the tool text exceeds the limit.
