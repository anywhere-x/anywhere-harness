---
id: mcp-http-approval-execution-instance
title: The original execution instance exits while fixed HTTP MCP waits for approval
proves: [TL-30]
edge: [工具与权限：固定 HTTP MCP 等待审批时原执行实例退出]
---

English | [中文](mcp-http-approval-execution-instance.zh.md)

## Given

The tool source is fixed on an authenticated device. Two independent calls each go into human approval.

## When

1. Keeping the original execution instance and the current authorisation, approve the first call.
2. While the second call waits for approval, shut down the device execution instance. Bring a new instance online at the same connection entry, then approve the second call.

## Then

- The first call follows the binding and arguments at approval time, and returns its result when done.
- The second call ends with `RUNTIME_INSTANCE_MISMATCH`. There is no tool dispatch row, and the new instance did not receive that call.

## Glossary

- **Execution instance** means one run of the device Runtime, which owns the connection and handles used by this call.
