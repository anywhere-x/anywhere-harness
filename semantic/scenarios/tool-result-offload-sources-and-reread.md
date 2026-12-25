---
id: tool-result-offload-sources-and-reread
title: A large result shares the offloading whatever its source, the tool state declaration is kept, and the offloaded text can be read back by bytes
proves: [TL-19]
edge: [工具与权限：大结果来自内置工具、MCP 或外部等待答复]
---

English | [中文](tool-result-offload-sources-and-reread.zh.md)

## Given

The product declares a fixed tool result limit and the current device's data root. The limit is also declared as a window percentage.

## When

1. The built-in Grep hits three lines in a file where one line exceeds the limit, and returns text exceeding the limit.
2. Declare the limit with `"1%"`, and have an MCP tool return the same text exceeding the fixed limit, first under a wide window and then under a narrow window.
3. An MCP tool returns over-limit text containing Chinese characters and emoji, and at the same time declares a tool state. Do this in a session with a data root and in one without a device data root respectively.
4. With a data root, the model uses Read to read back the retained full text: first 40 bytes, then 8 bytes from the byte position declared as 1, then 3 bytes from byte 2, and finally the next page from the continuation position declared by the first page.
5. Another run receives an over-limit external wait reply (containing Chinese characters and emoji), and afterwards goes into the next round of model requests.

## Then

- The Grep result is shrunk into a preview within the limit with a full-text reference, and the retained file equals byte for byte the text Grep itself returned; Grep's tool name and outcome are unchanged, and the result carries no source-bounded declaration.
- Under the wide window the percentage limit is larger than the text, and the text is returned as is; under the narrow window the preview is exactly the character count converted from 1% of the window.
- In both sessions the tool state declaration is persisted as is with the tool result, keyed by the tool name. With a data root it carries a `tool_result_offloaded` reference, and the retained file equals byte for byte the tool text; without a device data root it carries `tool_result_offload_failed`, the `payload` is empty, no path is declared, and there is no retained file under the data root.
- The first page read back is exactly 40 bytes (five complete `a字🙂`), `file_read_range` declares `offset=0, next_offset=40, eof=false`, and the result declares `source_bounded`. Byte 1 is the start of `字`, and reading 8 bytes from there yields `字🙂a`. Reading 3 bytes from byte 2, the two ends fall in the middle of `字` and of `🙂` respectively, and `字🙂` is returned. The range reminder says the start was adjusted from 2 to 1 and the end from 5 to 8, and reading continues from 8. The next page starts from the 40 declared by the first page, the two pages joined in order form the beginning of the original text, the retained file content is unchanged, and there is still only one file in the directory.
- The external wait reply and the MCP result go through the same offloading path: the model receives a preview of the first 1000 characters and a `tool_result_offloaded` reference, the retained file equals byte for byte the reply, the tool outcome and execution identity are unchanged, and the reply does not re-send the original tool call.

## Glossary

- **Full-text reference** means the device file location the producer declares, used for reading the complete result on demand.
- **Source-bounded declaration** means a tool uses `text_result_policy="source_bounded"` to state explicitly that the body is already bound by this allocated quota, and consumers skip the generic trimming and offloading accordingly.
- **Tool state declaration** means the `tool_state_update` a tool returns with its result, describing the state this call changed and later calls are to follow.
