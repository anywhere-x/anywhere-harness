---
id: mcp-http-fixed-pool-isolation
title: The fixed-device HTTP MCP connection pool is isolated by binding, Runtime and authorisation domain
proves: [TL-29]
edge: [工具与权限：固定 HTTP MCP 同参数跨授权域、Runtime 或 binding]
---

English | [中文](mcp-http-fixed-pool-isolation.zh.md)

## Given

The configuration declares HTTP MCP fixed on a hidden running device, with the same URL, headers, timeout and stateful. The device Runtime holds one connection pool,
and every `mcp.open` carries the authorisation domain the device derives from the verified credentials and the declared scope.

## When

1. Under the same binding and the same Runtime, two runs in turn open the same source statelessly.
2. Another device opens the same source with the same URL; the stateful source of the same device is opened by two sessions separately.
3. The device initialises with two legal declared scopes that differ only by one ordinary file operation; each derived authorisation domain opens the same URL into the same connection pool,
   and a handle of one domain is used to send a call in the other domain.
4. After the same device Runtime reconnects and changes instance, open the same source again with the same URL.

## Then

- A stateless source with the same binding and the same authorisation domain reuses the same instance across runs (TL-29).
- Different bindings are isolated; a stateful source is additionally isolated by session, and does not borrow a stateless connection (TL-29).
- A different declared scope means a different authorisation domain: the same URL gets different instances under different authorisation domains, and the same authorisation domain still reuses; a handle of one domain is unreachable in another domain,
  is rejected as the instance not existing and not executed; the authorisation domain does not enter the journal (TL-29).
- After the Runtime instance is replaced, the previous protocol session is no longer shared (TL-29).

## Glossary

| Term | Meaning |
|---|---|
| fixed-device HTTP MCP | A tool source that explicitly declares device and has that device run the complete HTTP MCP protocol client |
| authorisation domain | The identity the device derives from the verified credential subject and the declared scope; different domains cannot share the same MCP connection |
| device binding | The real route the engine registers for a device connection, different from the display device reference |
| declared scope | The set of operations and switches the trusted host declares when initialising the device; it is not a request input |
