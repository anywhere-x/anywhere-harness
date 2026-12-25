---
id: mcp-pool-http-effective-key
title: HTTP matches by connection parameters after unsealing and normalisation
proves: [TL-22]
edge: [工具与权限：HTTP headers 归一、密钥重封存与业务上下文变化]
---

English | [中文](mcp-pool-http-effective-key.zh.md)

## Given

HTTP MCP connections can be observed for their initialisation count; the same key can be sealed into different ciphertext envelopes. Each call can read its own business context.

## When

1. Declare the same headers with different object key orders and different HTTP header-name casing, and call after re-sealing the same key.
2. Without changing the connection parameters, modify the tool source name and the business meta, and switch between omitting timeout and its equivalent default value.
3. Modify the actual URL, header value, the unsealed key and the effective timeout respectively, then call.

## Then

- Header-name casing, object order, key re-sealing and equivalent default values add no connection; name and meta do not change the HTTP matching.
- Every request carries the business meta declared this time, and the HTTP header values keep their original meaning; the business context from when the connection was created is not reused.
- An actual change of URL, header value, real key or timeout obtains a different connection; the Key and the unsealed values appear in neither ordinary responses nor logs.
