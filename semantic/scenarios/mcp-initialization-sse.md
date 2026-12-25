---
id: mcp-initialization-sse
title: Preparation progress is visible while a tool source's manifest has not yet returned
proves: [SV-13, SV-09, SV-01, TS-07, TS-08]
edge: [服务接口：外部工具源连不上]
---

# Preparation progress is visible while a tool source's manifest has not yet returned

English | [中文](mcp-initialization-sse.zh.md)

## Given

The agent has established an observation connection and is configured with two new MCP tool sources. The two sources are controlled separately and wait for release after receiving the manifest request.

## When

1. Start a run, wait until both sources have received the manifest request, and do not release yet.
2. Release one source successfully, then have the other source return a failure.
3. Start another round, keep one source waiting, and have the user stop the run during the wait.

## Then

- The two requests need not wait for each other. While the manifest has not yet returned, the observation connection has already received each source's own `mcp_prepare`, with no prepared result at this point.
- After each source ends, its own preparation entry is removed. The failure result appears in the agent status once committed, and the run goes on as usual.
- The observation connection receives a notice listing the MCP tool sources that failed in this batch and the reason codes. Successful sources do not appear in the notice. Reopening the timeline or reading that run's details, the notice's identity and content are the same.
- After the stop that run has no leftover preparation entries, and a late response cannot restore the entries either.

## Glossary

- **Preparing a tool source**: obtaining the tool source's manifest for this run and recording success or failure.
