---
id: provider-stream-malformed
title: Three kinds of truncated provider stream - no terminal event, argument concatenation not legal JSON, unknown type
proves: [PV-03, PV-01]
edge: [地基：流结束但没有终止事件, 地基：工具参数的增量拼接不是合法 JSON, 地基：`model.provider` 写了未知取值, 地基：同一场景在三种协议下回放]
---

# Three kinds of truncated provider stream - no terminal event, argument concatenation not legal JSON, unknown type

English | [中文](provider-stream-malformed.zh.md)

## Given

Reproduced with a real engine process and a scripted model service.

## When

1. The Responses stream ends normally at a complete event boundary. Body and reasoning entries explicitly completed have been received, or a complete tool call, but the provider has not sent the terminal event for the whole response. There are also controls that send only deltas, still have an unfinished entry or tool call, receive an explicit error event, or have the HTTP read interrupted (PV-03, PV-05).
2. The concatenated tool-argument deltas are not legal JSON, or yield legal JSON that is not an object: the adapter keeps the tool call's identity and declares a decode error (PV-03).
3. `model.provider` is written with an unknown value: request-configuration loading errors and names the field, and this run does not start — which protocol implementation is used is declared by the request configuration, and there is no `provider` section in the deployment configuration to fall back on (PV-01, CF-13).
4. The same scenario is replayed under the three protocols: apart from the model name and the usage numbers, the journal is identical (PV-01).

## Then

- Explicitly completed body, reasoning and tool calls are closed out completely, and usage not received stays unknown. An empty stream, half-finished output and unfinished entries are retryable. An explicit error and an HTTP read interruption keep their original classification (PV-03, PV-05).
- The identity and decode error of a call with bad arguments can be recovered from the journal. The model receives a correction prompt, and the original text is not used as tool arguments (PV-03).
- Protocol differences do not leak into the journal: switching protocol does not change the shape of the facts (PV-01).

## Glossary

- **Empty stream**: a model call ends without any output at all; handled as a retryable failure.
