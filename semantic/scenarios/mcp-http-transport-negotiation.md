---
id: mcp-http-transport-negotiation
title: A legacy HTTP+SSE endpoint degrades automatically to connect, and failures do not hit the wrong thing
proves: [TL-33, TL-26, TL-25]
edge: [工具与权限：HTTP MCP 端点只支持旧版 HTTP+SSE 传输]
---

# A legacy HTTP+SSE endpoint degrades automatically to connect, and failures do not hit the wrong thing

English | [中文](mcp-http-transport-negotiation.zh.md)

## Given

One real engine process, configured with several `transport: http` MCP tool sources. The fixture server can play, separately, a service that supports only the legacy
HTTP+SSE (GET establishes the stream, the `endpoint` event gives the message endpoint, POST receives JSON-RPC, responses go over the event stream),
and a Streamable service that returns 401, 404, 405, 415, 500, a connection reset or a long silence on demand.
The configured URL and the message endpoint demonstrate the absolute-address and the relative-path spellings respectively.

## When

1. Configure a source that supports only the legacy HTTP+SSE and start a run: the Streamable initialize gets 404, and the engine then degrades at the same execution point —
   GET establishes the event stream, the first `endpoint` event is parsed, initialize is POSTed to the message endpoint, the handshake completes and the tool manifest is fetched back.
2. Run it again with a configuration whose message endpoint is an absolute address; then have the degraded connection complete one tool call, and afterwards silence the event stream for more than 120 seconds.
3. In turn, change the Streamable service's reply to 401, 500, a connection reset, and a long silence to initialize, each configured as an independent source, and start runs.
4. Have a source already connected over the legacy transport disconnect the event stream during a call; have another connected source's message endpoint answer 404 to subsequent POSTs.

## Then

- The source of step 1 prepares successfully: the manifest comes from the responses on the event stream, and `tools.resolved` and the tools visible to the model are no different from a Streamable source;
   the fixture received exactly one Streamable initialize (404) and one degraded connection, with no third attempt.
- Both spellings of the message endpoint resolve to the same address; the degraded connection renews the idle lease at the start and end of protocol requests, is reclaimed after being silent for more than a complete idle period,
   and a new acquisition afterwards starts negotiating again from Streamable HTTP instead of reusing the legacy transport.
- Each source of step 3 closes out with the original error: 401 as an authentication failure, 500 and the connection failure as unreachable, and silence as a timeout; none of them initiates
   a degradation attempt, and none rewrites the error code.
- In step 4 both the stream break and the endpoint 404 invalidate the connection and remove it per TL-26, and the current call ends with the original failure without replay; a later explicit new call
   reconnects, still starting from Streamable HTTP.

## Glossary

- **Degradation** means the one-time attempt to switch to the legacy HTTP+SSE transport after the Streamable initialize receives 404/405/415.
- **Message endpoint** means the POST address returned by the legacy transport's `endpoint` event; a relative path is resolved against the configured URL.
