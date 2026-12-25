---
id: toolsource-prepare-resume
title: Tool-source preparation crash and recovery - prepare once more, and resuming does not re-initialise
proves: [TS-08, TS-05]
edge: [地基：准备工具源时崩溃, 地基：已准备过的执行在等待后恢复]
---

# Tool-source preparation crash and recovery - prepare once more, and resuming does not re-initialise

English | [中文](toolsource-prepare-resume.zh.md)

## Given

Reproduced with a real engine process and a scripted model service. A run of the main agent `m` is to use a product tool source (a remote MCP server).

## When

1. The node crashes halfway through preparing the tool source (for example, the manifest has just been fetched and the row not yet written): the node taking over prepares it once more (TS-08) — preparation is re-entrant, and half a manifest is not taken as completed.
2. A run already prepared suspends (waiting for the product's answer) and then resumes: it uses directly the manifest recorded at the time and does not re-initialise the tool source (TS-05).
3. In an isolated fixture the source journal of the tool manifest is made unable to provide definitions, and the context detail and the recovery snapshot are read separately.

## Then

- After a crash, preparation is redone once and no half-finished state lands (TS-08).
- The recovery path does not repeat the handshake (TS-05).
- The recovery snapshot and the context detail still obtain the corresponding tool manifest from the committed agent view.

## Glossary

- **Preparing a tool source**: the step before a run starts that gathers the tool manifest and records its source.
