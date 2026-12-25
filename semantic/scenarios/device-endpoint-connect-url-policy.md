---
id: device-endpoint-connect-url-policy
title: The connect URL policy for device endpoints
proves: [DE-01]
edge: [服务接口：反向连接 URL 为非回环明文或含禁止成分]
---

English | [中文](device-endpoint-connect-url-policy.zh.md)

## Given

The product host can create self-managed devices and can also establish a bridge for a device Runtime it manages itself. The target engine's URL may carry a deployment prefix.

## When

1. For each of the two access modes the host submits a canonical `wss://`, a loopback `ws://` and a non-loopback `ws://` connection URL, omitting the plaintext configuration or passing `false`.
2. The host explicitly chooses plaintext transport for the same non-loopback `ws://`.
3. After choosing plaintext transport, the host submits a wrong protocol or route, and connection URLs containing URI credentials, a query string or a fragment.

## Then

- By default `wss://` and loopback `ws://` are accepted, and non-loopback `ws://` is rejected.
- Both access modes accept a non-loopback `ws://` that has explicitly chosen plaintext transport and has the correct route, and a deployment prefix may be carried.
- Both access modes reject a URL containing a forbidden component, even when the host has explicitly chosen plaintext transport.
