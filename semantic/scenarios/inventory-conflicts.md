---
id: inventory-conflicts
title: Three manifest conflicts — a configuration name collision rejects the whole set, a self-reported colliding source fails, a mid-run source swap takes effect next step
proves: [TL-01, TL-07, TL-03, TL-05]
edge: [工具与权限：配置里外部工具与编排工具重名, 工具与权限：MCP 服务器自报的工具与已有工具全名相同, 工具与权限：子代理的清单里出现派遣工具, 工具与权限：执行中途配置换掉一个工具源, 工具与权限：MCP 服务器连不上、握手失败, 工具与权限：已准备过的执行在等待后恢复, 工具与权限：服务器没给 `annotations.readOnlyHint`]
---

# Three manifest conflicts — a configuration name collision rejects the whole set, a self-reported colliding source fails, a mid-run source swap takes effect next step

English | [中文](inventory-conflicts.zh.md)

## Given

Reproduce with a real engine process and a scripted model service. The manifest of main agent `m` contains the orchestration tools;
one product MCP server is to join.

## When

1. An external tool and an orchestration tool have the same name in the configuration: the whole configuration is rejected at the format validation stage (TL-01).
2. A tool the MCP server self-reports has the same full name as an existing tool: this source is handled as a preparation failure, its
   tools do not enter the manifest and do not overwrite the existing tool (TL-01, TL-07) — the later arrival yields to the earlier one.
3. A dispatch tool appears in a subagent's manifest: it is already trimmed at construction and will not appear; should it appear, it is
   rejected before dispatch (TL-03) — a subagent cannot dispatch further subagents.
4. The configuration swaps a tool source mid-run: the manifest changes from the next step, and this step is unchanged (TL-05).
5. The MCP server cannot be connected or the handshake fails: `tools.resolved` records failed with the reason; execution
   continues as usual, the failure is recorded in `tools.resolved`, and the model learns from the environment reminder at the next step boundary that the manifest lacks it (TL-07, CF-19) — one source failing does not drag down
   the whole run.
6. A run that has already been prepared resumes after waiting: the tools are rebuilt from the recorded manifest, without reconnecting to the
   server (TL-07).
7. The server gives no `annotations.readOnlyHint`: it is handled as having side effects and goes through default approval
   (TL-08, DC-04) — not saying read-only is taken as will write.

## Then

- Names are the key of the manifest: a collision in the configuration rejects the whole set, and a collision at run time rejects the later arrival (TL-01, TL-07).
- Manifest changes take the step as the unit of effect (TL-05); a source failure takes the source as the unit (TL-07).
- A missing annotation is interpreted on the conservative side (TL-08).

## Glossary

- **Preparation** means the step before a run starts that aligns the manifests of the tool sources and writes `tools.resolved`.
