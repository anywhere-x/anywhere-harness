---
id: mcp-pool-invalid-close
title: An invalidated resource is not replayed, and HTTP terminates per the standard
proves: [TL-26]
edge: [工具与权限：共享连接失效与 HTTP 协议会话终止]
---

English | [中文](mcp-pool-invalid-close.zh.md)

## Given

The HTTP and STDIO MCP services can observe call counts and connection identity; the HTTP service can return an MCP protocol session id, and can choose to support DELETE or refuse it with 405.

## When

1. Invalidate the connection or the STDIO process during a call that may produce side effects.
2. After recording the failure, have the model explicitly issue a new call.
3. Reclaim an HTTP connection carrying a server protocol session id, having the server accept DELETE or return 405; then reclaim a connection without that id.

## Then

- The current call ends with the original failure, is attempted only once, and is not replayed for an automatic reconnect; the invalidated connection is removed from the pool.
- A later explicit new call creates and initialises a new resource, and does not get the invalidated connection or an old handle.
- When there is a protocol session id, DELETE goes to the original MCP endpoint carrying the protocol session and the necessary connection headers; with 405 the local release still completes, with no tool call retry.
- When there is no protocol session id only local resources are released, and the engine session_id is not fabricated or used to terminate the protocol session.
