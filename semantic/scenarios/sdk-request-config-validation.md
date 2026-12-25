---
id: sdk-request-config-validation
title: The SDK checks the configuration before sending and keeps the complete declaration
proves: [SK-14, SK-03, CF-17, CF-23, PM-28]
edge: [服务接口：SDK 收到未知配置字段、错误类型或明文密钥, 服务接口：SDK 收到合法加密配置或需要引擎裁决的声明]
---

# The SDK checks the configuration before sending and keeps the complete declaration

English | [中文](sdk-request-config-validation.zh.md)

## Given

The product sends a user message through the SDK; the configuration contains model, context, permission, MCP, devices, workspaces, skills, budget, subagents and hooks. The product also reads the configuration from dynamic JSON.

## When

1. The product submits an unknown field, a wrong type, non-standard JSON, a persistent sealed envelope and a plaintext key, separately.
2. The product submits a complete legal configuration, keeping the model identity, the permission preset and the display name, and declares transport-encrypted values in both an ordinary field and a dynamic extension object.
3. The product submits a permission preset or device reference needing the engine's decision, and also sends messages omitting the configuration and with an explicitly empty configuration.
4. The product checks the dynamic configuration separately, then modifies the original object and sends, verifying that sending still re-checks the current declaration.

## Then

- An illegal configuration is rejected before the network request happens; the error states only the field location and the failure category, echoing back neither the original value, the ciphertext, the key nor the dynamic object keys; standalone validation and send-time validation use the same machine contract.
- A legal configuration enters the request as it is, filling in no default values, expanding no permissions, removing no model identity or permission echo field, and the input object is not modified; a transport-encrypted value is not decrypted on the client.
- Permission preset expansion, the parent ceiling, device references and capabilities and the decryption result are decided by the engine; the SDK probes no resources, infers no identity and stores no effective configuration.
- An omitted configuration stays omitted, and an explicitly empty configuration stays an empty object; the current input is always validated before sending, and an earlier validation pass is no exemption for a later send.

## Glossary

- **Transport-encrypted value**: a value the product declares with `$enc`, decrypted and re-sealed by the engine.
- **Configuration shape**: the field set, field types and fixed structure, containing no deployment or in-flight resource facts.
