---
id: http-endpoint-schemes
title: A network endpoint cannot read engine host files through other protocols
proves: [CF-26]
edge: [地基：网络端点使用非 HTTP 协议或重定向到非 HTTP 地址]
---

English | [中文](http-endpoint-schemes.zh.md)

## Given

The cloud engine forbids local devices. The product may declare network addresses for models, HTTP devices, HTTP MCP and hooks; on the engine host there is one file containing nothing sensitive, used only for this scenario.

## When

1. The product declares file, FTP, data or protocol-less addresses in the main model, the subagent model, the review model and the HTTP device address separately, submitting them through the SDK, the session configuration and the direct device operation entry.
2. In the paths of restoring an existing configuration and of using HTTP transport directly, an attempt is made to access the scenario file with a non-HTTP address; a legitimate HTTP service additionally returns a redirect pointing to a non-HTTP address.
3. Legitimate HTTP/HTTPS addresses are used, and the HTTP service returns a normal response or a relative HTTP redirect.

## Then

- Illegal plaintext endpoints are rejected when the configuration is submitted; a transport-encrypted value stays opaque in the SDK, but the address after unsealing still cannot bypass the engine's transport boundary.
- The transports of the main model, subagents, review, compaction, direct device operation, HTTP MCP and hooks all reject non-HTTP addresses, calling no file, FTP or data protocol handler, reading the scenario file, and echoing neither the original address nor credentials.
- When the device's initial address is rejected, it is explicit that nothing was sent; when a rejection comes after an HTTP redirect has been received, the real send stage is kept, and an operation that may have happened is not explained as not executed.
- Legitimate network requests and HTTP/HTTPS redirects keep working; local loopback, private networks, single-label hosts and dynamic ports are not additionally forbidden, and the existing behaviour of program resources and the startup lock file is unchanged.

## Glossary

- **Network endpoint**: the target address to which the engine issues an HTTP request.
- **Redirect**: the response by which an HTTP service asks the client to request another address instead.
- **Transport-encrypted value**: a value the product declares with `$enc`, which the engine decrypts and re-seals.
