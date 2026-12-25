---
id: mcp-declared-tools-delta
title: The delta of declared MCP tools
proves: [SV-15]
---

English | [中文](mcp-declared-tools-delta.zh.md)

## Given

The product configures three MCP tool sources for the same agent, each declaring its own complete tool manifest. This run will make two model calls in succession.

## When

1. Record the first model request's tool definitions and the tool-assembly row on the public journal.
2. Submit a configuration patch before the first model request ends. The patch modifies the first source's tool definitions, removes the second source, and keeps the third source as it is.
3. Wait for the same run to issue the second model request, and read the Context, the agent status and the public journal.

## Then

- The second model request and the Context use the updated tool definitions, the removed source's tools no longer appear, and the kept source's definitions continue in effect. The agent status's current source list removes the corresponding source in step.
- The journal delta lists only the changed and removed sources, still belonging to the same run. The original assembly row keeps its original coordinates and definitions and remains readable.
- With no actual MCP tool call, none of the three explicit manifests needs to connect to a tool source.

## Glossary

| Term | Definition |
|---|---|
| step boundary | the position where the execution reads in the waiting configuration and messages, then issues the next model call |
| tool assembly | the engine determining the tool declarations available to this model call and writing the result into the journal |
