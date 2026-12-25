---
id: mcp-pool-discovery-context
title: A shared connection shares neither the run's manifest nor the call identity
proves: [TL-22, TL-23, TS-05, TS-06]
edge: [工具与权限：共享连接上的独立 run 清单与调用身份]
---

English | [中文](mcp-pool-discovery-context.zh.md)

## Given

The main agent, subagents and later runs of the same session share a live HTTP or STDIO resource. The server can return an updated manifest, or make one manifest discovery fail, and records the context of each request.

## When

1. The main agent's first run discovers the manifest and makes a call; after the server manifest is changed, the subagent and the main agent's later run start respectively.
2. Within a run that already has a record, wait for a resumption, change directory, remove and re-add a same-named source, and modify the internal connection parameters; then add a new source name at a step boundary.
3. Make another source name's discovery fail, then repeat the resumption and configuration operations within this run.
4. Each agent and run issues tool calls carrying different business meta, permissions and call ids.

## Then

- Each agent run completes and saves its own discovery independently per source name; even though the protocol connection is shared, it gets the server manifest as of this discovery.
- An existing success or failure record is always reused within this run; a same-named re-add after removal and a parameter change do not probe again; only a new name for which this run has no record yet gets a supplementary discovery. The manifest changes only at step boundaries.
- A newly created protocol connection may initialize, but MUST NOT re-read this run's saved manifest, and does not overwrite the old discovery record with the new handshake capabilities.
- Every call's session_id, agent_id, run_id, call_id, permissions, workspace and business meta belong to the agent making this call, and the context of the connection's creator is not reused.
