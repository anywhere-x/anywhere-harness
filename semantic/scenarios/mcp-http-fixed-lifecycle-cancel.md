---
id: mcp-http-fixed-lifecycle-cancel
title: Long requests, cancellation, invalidation and cross-run discovery of fixed-device HTTP MCP
proves: [TL-29, TL-30]
edge: [工具与权限：固定 HTTP MCP 长请求、取消、失效与跨 run 发现]
---

English | [中文](mcp-http-fixed-lifecycle-cancel.zh.md)

## Given

The configuration declares HTTP MCP fixed on a hidden running device, and the URL uses that device's loopback. The device Runtime holds one protocol session; several runs in turn use the same source.

## When

1. The response of one call exceeds the engine's send deadline but still returns within the response budget configured upstream.
2. Two calls in the same round share one protocol session, and the upstream suspends only one of them; the user stops the run.
3. Another call times out; the device receipt of yet another call is lost after the device completes, and the device then reconnects.
4. Several consecutive runs of the same source each prepare the tool source and call.

## Then

- The long request completes normally within the budget, and the upstream receives the call only once (TL-29).
- The stop sends only one cancellation notice upstream, pointing at the suspended request; the other call of the same round completes normally; the shared protocol session is not closed, and no DELETE is sent (TL-29).
- The timeout and the lost receipt are both recorded as sent, result unknown, and are not automatically replayed; after the reconnect the upstream call count does not increase (TL-30).
- Each run does exactly one manifest discovery; a stateless source reuses the same handshake across runs, a stateful source is additionally isolated by session, and different device bindings are isolated (TL-29).

## Glossary

| Term | Meaning |
|---|---|
| fixed-device HTTP MCP | A tool source that explicitly declares device and has that device run the complete HTTP MCP protocol client |
| send deadline | The deadline by which the engine waits for the device to send out the request; past it the request may still complete within the configured response budget |
| result unknown | The request has been sent but there is no trusted result; at this point it cannot be asserted whether the external side effect happened, and it is not replayed |
| device binding | The real route the engine registers for a device connection, different from the display device reference |
