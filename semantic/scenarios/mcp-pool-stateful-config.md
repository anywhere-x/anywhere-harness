---
id: mcp-pool-stateful-config
title: HTTP defaults to stateless, and STDIO is fixedly stateful
proves: [TL-21]
edge: [工具与权限：HTTP stateful 缺省、非法值与 STDIO false]
---

English | [中文](mcp-pool-stateful-config.zh.md)

## Given

The product provides an HTTP or STDIO MCP declaration; the configuration can be loaded through a normal request, or handed to the tool source directly.

## When

1. Omit stateful for HTTP, give false and true explicitly, and omit stateful for STDIO or give true explicitly.
2. Then give stateful a string, a number, null, or give STDIO false, respectively.
3. Repeat the above through both entries: the normal request and building the tool source directly.

## Then

- Both entries use the same default rule: omitting for HTTP equals false, and omitting for STDIO equals true.
- true/false for HTTP and true for STDIO are all usable; an illegal type and STDIO false are explicitly rejected at the configuration validation stage, producing no connection or process.
