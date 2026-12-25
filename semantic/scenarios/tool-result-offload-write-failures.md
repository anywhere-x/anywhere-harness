---
id: tool-result-offload-write-failures
title: When the full text cannot be written to the device, the preview is kept, a save failure is pointed out, and no reference is fabricated
proves: [TL-19]
edge: [工具与权限：当前设备无数据根或全文写入失败]
---

English | [中文](tool-result-offload-write-failures.zh.md)

## Given

The product has configured a tool result limit. An MCP tool normally returns text exceeding the limit. The writable scope of the device data root is decided by the deployment configuration.

## When

1. Call the tool in a session without a device data root.
2. Call again in another session bound to a local device, where `tool-results` under the data root is already occupied by an ordinary file.
3. In a third session, the device data root is readable but not within the device's writable scope; call again.
4. In another session without a device data root, the tool returns over-limit text containing Chinese characters and emoji, and at the same time declares a tool state.

## Then

- The first three calls all keep the tool id, name and original outcome. The model receives the preview within the limit, and the persisted body is identical to that preview.
- Both the model message and the persisted result carry only a `tool_result_offload_failed` reminder, the `payload` is empty, no device, path or byte count is declared, and none declares that the full text has been saved.
- In the fourth call, the state the tool declares with the result is persisted as is with the tool result, keyed by the tool name; the body is the first 1000 characters, likewise carrying only the save-failure reminder.
- The content of the existing file is unchanged; there is no extra full-text copy under the data root, and no fallback file in other directories within the writable scope either.

## Glossary

- **Full-text preview** means the limited body handed to the model after the tool text exceeds the limit.
- **Tool state declaration** means the `tool_state_update` a tool returns with its result, describing the state this call changed and later calls are to follow.
