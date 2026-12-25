---
id: subagent-observation-optional-arguments
title: Subagent queries keep optional-argument semantics, and an erroneous call can be corrected by the hint
proves: [PV-10, BL-29]
edge: [地基：Responses 工具有可选字段或嵌套对象, 工具与权限：模型为首次读取填满占位参数并在报错后重试]
---

English | [中文](subagent-observation-optional-arguments.zh.md)

## Given

The main agent already has a subagent it can read. The tool declares the run id, the record id and the continuation cursor as provided on demand, and the model calls the tool through Responses or another supported protocol.

## When

1. Hand a tool with optional fields and nested objects to the model endpoint, and check the required set in the actual request.
2. The main agent reads the summary, the first page of history and a single record by the built-in prompt examples, then keeps reading by the real ids and cursor returned.
3. The main agent wrongly fills inapplicable fields with dots, dummy, latest and braces, and after receiving a rejection retries by the correction steps in the error.

## Then

- A Responses function tool explicitly declares strict as false, and the original schema and nested fields stay unchanged; other protocols keep their own tool shapes, and optional fields are not to be filled up as null or placeholder strings.
- The prompt the main agent receives contains three minimal legal call examples; all examples conform to the tool argument contract and can be executed; the summary and history do not require a record id, and the first read does not require a cursor.
- An illegal call is rejected before dispatch, and the error states explicitly that cursor, item_id or run_id should be omitted and the legal way to continue reading, not just repeating the invalid cursor; a placeholder value is not treated as the default query.
- After switching to the minimal legal arguments, the same subagent's work can be read; the target's state, journal and inbox do not change because of the error or the correction; the existing real-cursor continuation behaviour stays effective.

## Glossary

- **Optional field**: the whole key is omitted when there is no use for it; it does not mean filling in an empty string or a made-up value.
