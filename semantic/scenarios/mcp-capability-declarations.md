---
id: mcp-capability-declarations
title: MCP prepares the manifest by the explicit capabilities object, and a reconnect handshakes again
proves: [TL-07, TL-11, TL-12, TS-05]
edge: [工具与权限：能力声明为空对象, 工具与权限：能力声明不是对象, 工具与权限：断开连接后重新准备]
---

# MCP prepares the manifest by the explicit capabilities object, and a reconnect handshakes again

English | [中文](mcp-capability-declarations.zh.md)

## Given

The server explicitly declares the tools, resources or prompts capability in the handshake; the capabilities object may be empty.
Some servers provide only resources or prompts and do not implement the tool manifest interface.

## When

1. Prepare respectively a resources-only server, a prompts-only server and a server mixing all three capabilities; prepare again on the same connection.
2. Try a response whose top-level capabilities or a concrete capability value is not an object.
3. Register a new resource in the resource manifest and prepare again; keep the original manifest record for restoration.
4. Close the connection; after the server reconnects it declares only the prompts capability, and it is prepared again.

## Then

- An empty object also means explicit support; each capability gets the corresponding tool shape, and only the manifests of declared capabilities are requested (TL-07, TL-11, TL-12).
- An illegal shape is refused with `mcp_invalid_response` before any manifest is read, and it does not continue with partial tools (TL-07).
- The same connection handshakes only once, and preparing again can read the updated manifest; restoring by the recorded manifest still yields the content of the old execution, without going online (TS-05).
- A reconnect handshakes again first, uses the new capabilities, and does not reuse the previous connection's capabilities cache (TL-07).

## Glossary

- **Capabilities object**: the functions an MCP server explicitly declares support for, key by key, in the handshake; an empty object is also valid, and nothing is guessed from truth values.
