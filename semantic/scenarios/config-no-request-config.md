---
id: config-no-request-config
title: Input with no effective model configuration is rejected at intake
proves: [CF-01]
edge: [地基：请求没带配置（代理从没读入过带配置的消息）]
---

English | [中文](config-no-request-config.zh.md)

## Given

Reproduced with a real engine process. The deployment configuration declares only how to assemble things: storage, bus, listen address, with no model section.

## When

1. The product submits a user message to a new session, omitting `config`, and then queries the result by the original request id.
2. The product submits another message to the same session, carrying a configuration but with no model declaration, and then queries the result by the original request id.
3. The product submits a third time, this time with the model catalogue and the main agent's model selection.

## Then

- Both of the first two requests are accepted into the inbox. At intake the engine records `input.rejected` under each one's original request id, with error code `INVALID_CONFIG`.
- Neither rejected input triggers a Run or changes the effective configuration, and the queue is empty after processing.
- The third request starts a run in the same session, and the actual call uses the model the product selected. That request is intaken only once.

## Glossary

- **Fallback model**: a model the engine would choose by default when the product gives no configuration; this design has no such layer.
- **Intake**: the stage where the engine takes accepted input out and verifies the effective configuration.
