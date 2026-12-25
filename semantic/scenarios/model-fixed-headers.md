---
id: model-fixed-headers
title: The product declares fixed model request headers
proves: [CF-24, PV-06]
edge: [地基：固定扩展头重名、非法或覆盖保留头, 地基：产品声明固定请求头或移除声明]
---

English | [中文](model-fixed-headers.zh.md)

## Given

The product declares an ordinary fixed header and a ciphertext fixed header for the model; the main model, subagents, review and compaction each use their own effective configuration.

## When

1. The complete configuration is saved and reloaded, and requests are sent through the three model protocols.
2. Requests are sent again after the declaration is removed.
3. Duplicate names differing in case, illegal values and reserved-header overrides are declared separately.

## Then

- The ordinary header and the decrypted fixed header reach the corresponding endpoints, and the configuration and persistent records are still ciphertext.
- The model name triggers no extra header or behaviour, and sending stops after the declaration is removed.
- All call entries preserve the reserved fields, an illegal declaration is rejected before going out, and the error contains no header value.

## Glossary

- Fixed header: an HTTP request header declared directly by the product's current effective configuration.
- Reserved header: a header the engine or transport layer is responsible for and that the product must not override.
