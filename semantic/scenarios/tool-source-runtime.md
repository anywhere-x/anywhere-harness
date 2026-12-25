---
id: tool-source-runtime
title: Tool sources deliver manifests, failure reasons and call results
proves: [TS-01]
---

English | [中文](tool-source-runtime.zh.md)

## Given

One run is configured with two HTTP MCP tool sources that need preparing. One declares the tool and tool-state protocols, and the other cannot deliver a manifest. Another run is opened to verify live output with a real Bash command.

## When

1. The Runtime prepares the two HTTP MCP tool sources. The model calls the successfully prepared tool in two consecutive steps. The first call returns a result and tool state, and the second call reads that state and returns only a result.
2. The Bash command first outputs a stretch of text and waits for release. The observer, having received the live output, releases it, and the command outputs the remaining text and exits.

## Then

- The successful source's tool declarations enter the model manifest. The failed source delivers an explicit reason, its tools do not enter the model manifest, and the run can still complete.
- The first call's tool state enters the journal together with the result, and the second call receives that state and returns a result accordingly. Both results enter the model context. The second declares no state update, and the saved tool state stays unchanged.
- The observer receives this call's live output before Bash completes, at which point there is no terminal result yet. After release, the journal has only one end result for this call, whose body contains the complete output.

## Glossary

- **Tool source**: an extension point that provides tool declarations to the Runtime and executes tool calls.
- **Tool state**: the latest value a tool declares along with a call result, for use by subsequent calls.
