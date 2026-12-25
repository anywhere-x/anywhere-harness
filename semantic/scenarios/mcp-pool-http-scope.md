---
id: mcp-pool-http-scope
title: Global HTTP reuse and stateful session isolation
proves: [TL-22, TL-24]
edge: [工具与权限：HTTP 无状态跨会话与有状态会话隔离]
---

English | [中文](mcp-pool-http-scope.zh.md)

## Given

Two engine sessions declare HTTP MCP with the same effective connection parameters; the first session has a main agent, subagents and several runs. The server can observe the initialisation and requests of each protocol connection.

## When

1. The two sessions first call separately with the default stateless declaration; the main agent, subagents and later runs of the same session also call.
2. Switch to stateful true and repeat the same calls.
3. Switch between the two declarations, and let one tool source and one run end first, then have the other users call.

## Then

- Stateless with the same parameters shares one live connection globally across the engine process, unaffected by session, agent or run.
- Stateful with the same session shares one live connection among the main agent, subagents and later runs; the two sessions use different connections.
- Stateful and stateless do not share connections; ending one user does not close the connection other users share.
