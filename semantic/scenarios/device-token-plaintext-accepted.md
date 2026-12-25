---
id: device-token-plaintext-accepted
title: A plaintext device token is accepted
proves: [DO-03]
---

English | [中文](device-token-plaintext-accepted.zh.md)

## Given

The current submission entry (`submit_pending_message`) can create a session with a complete declaration. The declaration contains
`devices: {"list": [{"id", "type", "root", "token"}]}`.

## When

1. Submit a declaration with `devices.list[0].token` in plaintext (not a `$secret` envelope).
2. Submit the response; the agent reads in that input and expands the effective configuration (`open_run`).
3. Inspect the committed configuration and the public read surface.

## Then

- Both submission and read-in are rejected: the configuration validation layer recognises that `token` is not a ciphertext envelope, treats it as an illegal declaration, and lands no row.
- The public read surface and the timeline contain no token plaintext.

(In the actual measurement both are accepted — this scenario is registered as a reproduction and belongs to the target behaviour of Q-0073.)
