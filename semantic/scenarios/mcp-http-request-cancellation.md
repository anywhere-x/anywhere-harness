---
id: mcp-http-request-cancellation
title: Stopping a long HTTP MCP request, and the per-request deadline, do not harm shared calls
proves: [TL-09, TL-22, TL-24, TL-25, L-09, S-01, SK-14]
---

English | [中文](mcp-http-request-cancellation.zh.md)

## Given

The same shared HTTP MCP client carries tool calls of different sessions; the server records each request's RPC identity, call context and cancellation notification, and a long request can be stopped before the response headers or in a long read of the response body.

## When

1. The product declares a 150-second request deadline for one HTTP source and omits the deadline for another; the request goes out after the configuration passes SDK validation, engine loading and persistence rebuild. Try respectively zero, a negative number, a non-finite number, a boolean, a string, null, a value above 300 seconds, and the HTTP deadline field on STDIO.
2. The user stops during a long call on a real engine run, or the advancer receives a stop hint after the execution right is reclaimed through the database; another session still has a request on the same client.
3. Cancel the task for a request whose response headers have not arrived and for one whose body is not fully read, and the server receives the cancellation notification; separately let a short-deadline request expire naturally.
4. When sending the cancellation notification fails, the local waiter ends, and a new independent request is then still sent through the shared client.

## Then

- The HTTP deadline keeps the product's declaration, and an omitted value is 30; illegal values are rejected at the strict inbound and loading boundaries, the SDK fills in no default, and STDIO keeps the device-side deadline semantics.
- The cancellation notification uses the original JSON-RPC request.id, distinct from the tool call_id; the original request carries the correct call context, and the notification reuses the necessary connection headers and the protocol session.
- Cancellation promptly closes the current long-read connection and waiter, and a failed notification does not block the stop either; the other shared request completes normally, the pool is not destroyed because of a single request's cancellation or timeout, and no session DELETE is sent.
- The total per-request deadline covers long reads of the response; a failure is returned as is and the call is not replayed.
- After the user stops, the journal still reads interrupted, unknown, and the old advancer appends no late result; a cancellation being delivered is not the server's confirmation of termination, rolls back no external side effect and restores no old write right.

## Glossary

| Term | Meaning |
|---|---|
| Single-request cancellation | Best-effort stopping of an RPC's subsequent execution, releasing that request's own connection and waiter |
| RPC identity | The JSON-RPC request.id, used by the server to pair a cancellation; distinct from the model's tool call id |
