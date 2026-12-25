---
id: system-prompt-assembly
title: The system prompt stays stable by effective configuration and agent role
proves: [CF-22]
edge: []
---

English | [中文](system-prompt-assembly.zh.md)

## Given

The product's persona, skill index and subagent definitions have taken effect. The session's main agent uses a custom id.

## When

1. Main-agent and subagent requests are made through OpenAI Chat, OpenAI Responses and Anthropic Messages separately. The main agent is passed a persona; the subagent is passed an empty persona or no persona.
2. A subagent is dispatched with a real scheduler. Keeping the main agent's effective configuration consistent, the model requests before the dispatch, after the dispatch and when the subagent result is read are recorded separately.

## Then

- All three protocols generate the system slot in the order engine constraints, persona, skill index, visible subagent definitions, appending the agent identity chapter at the end. An empty persona keeps its boundary tags. The engine's common explanation covers message tags, inbox waiting and background-process receipts. The main agent can distinguish a subagent's mid-run report from its closing result. The subagent sees the rules for sending messages to the main agent and automatically returning the final reply, and the skills declared in the configuration. It does not see the main agent's definition list.
- The identity chapter is the last chapter of the system slot, declaring the current session id and agent id: the main agent reads the session's main agent id, and the subagent reads its own subagent id. The developer context's system-slot directory lists it as `system:identity:0`, with the source declared as `identity`.
- The main agent's system slot is byte-identical before and after the dispatch and receiving the result. The executor identity and the result appear in their own model-context entries.

## Glossary

- **System slot**: the system message at the beginning of the model input, determined by the engine version, effective configuration, agent role and agent identity.
- **Agent identity chapter**: the section at the end of the system slot, stating the current session id and agent id.
