---
id: mcp-model-device-selection
title: The model tells MCP tool types apart and designates the device for STDIO calls
proves: [TL-28, TL-32, DV-24]
edge: []
---

English | [中文](mcp-model-device-selection.zh.md)

## Given

The product configures one HTTP MCP the engine connects to, one HTTP MCP a fixed device connects to, and one STDIO MCP. The agent's current workspace is on device A. Device B has another usable workspace.

## When

1. Read the model's tool descriptions and argument schemas, and call both kinds of HTTP MCP.
2. First omit the STDIO MCP's top-level `$device_id`, then fill in an unknown id, and finally select device B and provide the upstream business arguments at the same level. Read the model result, the device-side call record and the agent's current position.
3. Load respectively a pre-declared and a dynamically discovered STDIO manifest, in which one tool declares a same-named top-level argument `$device_id`.

## Then

- The original description of both kinds of HTTP MCP has only the `[HTTP MCP]` type marker appended. The model passes arguments by the upstream schema, and the connection place is decided by the configuration.
- STDIO MCP requires `$device_id` at the top level where the original business arguments live. Neither the model manifest nor the tool declaration in the Context lists device ids. Omitting it or naming an unknown device is rejected before dispatch. After B is designated, the MCP service on device B receives the original business arguments and runs the program. The session is still on A.
- A same-name conflict makes the whole STDIO tool source fail to load, and the diagnostic points at the conflict between `$device_id` and the engine-reserved argument.

## Glossary

- **Connection place**: the engine or the device that actually connects to the HTTP MCP service.
- **Running device**: the device that actually runs the STDIO MCP program, designated by this call.
