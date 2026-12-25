---
id: fixed-mcp-invalid-tool-receipt
title: A fixed MCP that has sent but returns an illegal result keeps result unknown
proves: [DE-06, TL-30]
---

English | [中文](fixed-mcp-invalid-tool-receipt.zh.md)

## Given

A fixed device takes over an MCP tool call through an authenticated reverse connection. The upstream has received the request, and the device is able to hand the paired response back to the engine.

## When

1. Have the upstream return a result without `content`, and a result containing an undeclared-type content item together with a tool status update, separately.
2. Contrast a JSON-RPC internal error that cannot confirm the side effect with a valid `isError: true` text result, separately.
3. Wait for each call to end durably, and check the journal, the device dispatch and the call received by the upstream against the original call and call identity.

## Then

- Both illegal results land as `interrupted`, with the machine error code `mcp_invalid_result`, the dispatch stage and result certainty being `sent/unknown`, and the tool status update not adopted.
- The JSON-RPC internal error keeps `mcp_error` and `sent/unknown`, and the journal does not publish the upstream error text. A valid `isError` lands as a tool failure, keeping the original body.
- The four calls each have only one corresponding dispatch and end journal row, and the device and the upstream each receive the original call once.

## Glossary

| Term | Meaning |
|---|---|
| Sent, result unknown | The request has reached the execution point, but what is returned is insufficient to confirm the tool's actual outcome. |
