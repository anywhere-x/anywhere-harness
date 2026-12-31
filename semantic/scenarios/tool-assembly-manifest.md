---
id: tool-assembly-manifest
title: A resumed run reuses the tool manifest, and the old assembly row can still be expanded
proves: [SV-15]
edge: [服务接口：同一执行跨挂起续跑，随后展开旧工具装配]
---

# A resumed run reuses the tool manifest, and the old assembly row can still be expanded

English | [中文](tool-assembly-manifest.zh.md)

## Given

The product has a session of its own and a session of another product. Its own main agent has built-in tools assembled by role, and an MCP tool source that needs manifest discovery and whose calls require human approval. That source's tools may wait for an external response after dispatch. The test tool source's persistent manifest contains display declarations and also non-public extension data.

## When

1. Start a run and have the model request that MCP tool. Record the sequence number of "tool assembly" on the public journal. Read the Context while the approval is suspended.
2. Restart the engine and approve the original block. Wait for the original call to suspend waiting for the external response, then respond to the original block. Record the tool declarations the model receives and read the Context again.
3. At the next legitimate step boundary read in a configuration removing the original MCP tool source and enabling a tool source with a new name. Read the Context and the public journal, opening the original assembly row with a general JSON viewer.
4. Page until reaching an assembly row whose body exceeds the limit, and attempt to read another product's journal. Separately, in a normal executing state simulate a private manifest needing completion being unreadable, then read the Context.

## Then

- The first Context and the original model request both declare that MCP tool and the built-in tools fitting the main agent's role. After approval the original action is dispatched only once, after the response it is still in the original run, and the model and the Context both reuse the committed dynamic declarations. The original source's `tools/list` is called only once in total.
- The model request and Context after the new configuration takes effect exclude the old source and add the new one. The old assembly row's journal JSON carries the original `run_id`, the sources and tool declarations of the time and the complete input JSON Schema. Built-in tools, sources enabled only later, and source-private details and adapter extensions are not in the old assembly row.
- A cross-product journal read returns `AGENT_NOT_FOUND`. A row whose body exceeds the limit keeps the journal coordinates, and the payload is explicitly `status=too_large`.
- When the private manifest is unreadable, the Context explicitly gives `projection_status=projection_unavailable`, still delivers the background and messages of the same read snapshot, and issues no `wire`.
- The Context mounts match the selected agent’s tools and source transports. The output schema stays in the developer read and never changes the native model tool. A failed source retains its status even when all sources failed.
