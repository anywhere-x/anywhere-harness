---
id: mcp-protocol-edges
title: Four MCP call failures — a timeout is not retried, a resources paging failure is treated the same, a uri outside the enumeration is rejected, a prompts expansion failure
proves: [TL-09, TL-11, TL-12]
edge: [工具与权限：调用中途连不上服务器或超时, 工具与权限：服务器声明 resources，清单却拿不到（分页失败）, 工具与权限：resource_read 给的 uri 不在清单里, 工具与权限：prompts/get 展开失败]
---

# Four MCP call failures — a timeout is not retried, a resources paging failure is treated the same, a uri outside the enumeration is rejected, a prompts expansion failure

English | [中文](mcp-protocol-edges.zh.md)

## Given

Reproduce with a real engine process and a scripted model service. One MCP server that has declared resources
and prompts.

## When

1. The server cannot be connected mid-call, or it times out: this call fails with the reason, with no retry (TL-09).
2. The server declares resources but the manifest cannot be fetched (paging fails): the same as a tool manifest fetch
   failure — that source's preparation failure is recorded in `tools.resolved`, and the model learns of it from the environment reminder at the next step boundary (TL-11, CF-19).
3. The uri given to `resource_read` is not in the manifest: argument validation rejects it at the schema layer by enumeration
   (TL-11) — the model cannot pick out anything outside the manifest.
4. `prompts/get` expansion fails: this call fails with the reason; the template does not enter the manifest or stays
   as it was (TL-12).

## Then

- All three kinds of failure close out as "this call fails with the reason", neither swallowed nor retried into double side effects
  (TL-09, TL-11, TL-12).
- The manifest is the only legal domain of resources and templates (TL-11).

## Glossary

- **resources / prompts** means the two kinds of things an MCP server exposes: read-only resources and message templates.
