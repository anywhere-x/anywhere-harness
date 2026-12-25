---
id: mcp-declared-tools
title: MCP tools are assembled per the product's declaration and connected on first call
proves: [TS-02, TS-03, TL-07]
edge: [地基：产品提交非空或空的 MCP 工具清单]
---


# MCP tools are assembled per the product's declaration and connected on first call

English | [中文](mcp-declared-tools.zh.md)

## Given

The product configures an MCP service and an available model. Model requests, the submitted tool manifest and MCP requests are all observable.

## When

1. Provide an explicit empty manifest and a non-empty manifest respectively, the latter covering direct HTTP, device HTTP and STDIO.
2. In another run, let the model call a direct-HTTP tool of the pre-resolved manifest for the first time.
3. Submit a configuration omitting the tool manifest as a control.

## Then

- An explicit empty manifest is a success with zero tools in the journal. A non-empty manifest's tool names, titles, parameter definitions and read-only annotations come from the product configuration, and the model uses that same definition.
- In the preparation stage there is no MCP connection or discovery request. The first call is what handshakes, then `tools/call` is executed under the original MCP name, and the result returns to the model.
- When the manifest is omitted, the engine handshakes and runs `tools/list`, using the definitions the service returns.

## Glossary

- **Pre-resolved manifest**: the complete tool definitions the product submits with the MCP configuration.
