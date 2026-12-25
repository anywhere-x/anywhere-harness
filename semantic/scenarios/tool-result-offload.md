---
id: tool-result-offload
title: The product configures a large tool result limit, and the full text can be read back in segments
proves: [TL-19]
edge: [工具与权限：工具结果恰好达到限额, 工具与权限：产品用固定 token 数或窗口百分比下发限额, 工具与权限：大结果来自内置工具、MCP 或外部等待答复, 工具与权限：大结果写完后、结局提交前中断并重试, 工具与权限：当前设备无数据根或全文写入失败, 工具与权限：模型分段回查全文或试图分段读图]
---

English | [中文](tool-result-offload.zh.md)

## Given

The product declares in the conversation configuration the context window, the tool result limit and the current device's data root.

## When

1. Configure the limit with a fixed number and with a percentage respectively, having the tool return text exactly at and exceeding the limit; call again after changing the window.
2. Repeat the check for built-in tools, MCP and external wait replies, and after saving read the reference again from the persistent context.
3. Interrupt when the full text has been saved but the outcome has not committed, then return the same body of the same call again.
4. Use Read's byte position and length to read back a full text containing Chinese characters and emoji, continuing from the returned next_offset; at the same time try reading from the middle of a character and reading an image in segments.
5. Make the device full-text write fail, and check the original tool outcome, the state declaration and the explanation returned to the model.

## Then

- Text at the limit stays as is, and over-limit text leaves only a limited preview; the complete UTF-8 body is saved under the current device data root.
- The limit comes from this step's configuration, and the percentage changes with the window; when omitted, 10% of the window is used.
- The full-text reference has an explicit device, path, media type and byte count, and is not lost after recovery; the model request does not automatically expand the full text.
- Retrying the same call with the same body adds no file copy; a UTF-8 text can be assembled back completely from its segments, the next position is declared by the producer, and reading from the middle of a character pads outward to complete characters and points out the actual range; images ignore a byte position and length passed alone or together, always read the whole image, and return an attachment or an insufficient-capacity error per the model's capability.
- A save failure has an explicit reminder and no success reference, and the original tool outcome, attachments and side-effect declarations stay truthful.

## Glossary

- **Full-text reference** means the device file location the producer declares, used for reading the complete result on demand.
