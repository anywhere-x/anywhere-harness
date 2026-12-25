---
id: tool-result-offload-limit-and-recovery
title: A tool result exactly at the limit is delivered as is, and an over-limit full text is reused after takeover
proves: [TL-19]
edge: [工具与权限：工具结果恰好达到限额, 工具与权限：大结果写完后、结局提交前中断并重试]
---

English | [中文](tool-result-offload-limit-and-recovery.zh.md)

## Given

The product declares a fixed tool result limit, and the device of the current space has a data root.

## When

1. An MCP tool returns text exactly at the limit.
2. Another run receives an over-limit external wait reply. The engine is interrupted after the device has saved the complete body and before the tool outcome commits.
3. Restart the engine, and have it take over the same run and deliver the reply already received.

## Then

- Text exactly at the limit is returned verbatim, producing no full-text file or offload reminder.
- After takeover the tool outcome commits as usual, and the model receives the body preview within the limit and a full-text reference pointing at the original file. The file content is still the complete reply, with no added copy, and the original tool call is not re-sent.

## Glossary

- **Full-text reference** means the location pointing at the complete body in the device data root.
