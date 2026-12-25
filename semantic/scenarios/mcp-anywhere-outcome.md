---
id: mcp-anywhere-outcome
title: A single Anywhere MCP call declares its outcome
proves: [TL-10, A-08]
edge: [工具与权限：调用结果声明 `anywhere-v1` 并返回合法的 `suspended`, 工具与权限：调用结果声明未知 `anywhere-*` 版本或违反出口字段契约]
---

# A single Anywhere MCP call declares its outcome

English | [中文](mcp-anywhere-outcome.zh.md)

## Given

The product session has been configured with an MCP tool that can be discovered and called over HTTP. The engine and the model call the fixture through real HTTP requests.

## When

1. The tool source returns the manifest by standard MCP. One call declares `anywhere-v1` in its result, returning `suspended` and a legal pending item.
2. After the engine restarts, the product submits an answer using the original item number.
3. A call result declares an unknown `anywhere-*` version, or, under `anywhere-v1`, returns a field combination the contract does not allow.

## Then

- The engine exposes the pending item to the product; after the answer the original Run and the original tool call continue, and the tool body is the content of the product's answer.
- The unknown version and the illegal combination both end that call with `mcp_invalid_result`, with no pending item. The tool source manifest stays available, and the Run can continue to completion.

## Glossary

- **Pending item**: a session item whose number the engine generates on suspension; the product submits an answer using that number.
