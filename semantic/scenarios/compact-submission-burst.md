---
id: compact-submission-burst
title: Small requests have a capped number of waiting positions when encrypted configurations are submitted concurrently
proves: [EW-01, N-14]
edge: [运行设施：通用等待位置已满，节点在途上限为 256]
---

English | [中文](compact-submission-burst.zh.md)

## Given

The node allows 256 Runs to be advanced at the same time, and requests with an encrypted configuration are occupying every decryption slot.

## When

1. 256 requests arrive at the same time, each with a request body of exactly 64 KiB. Then one more such request arrives.
2. Cancel the last request still waiting, then send one more such request.
3. Separately repeat the queueing with requests whose request body exceeds 64 KiB each, and send the 129th request.

## Then

- 256 small requests can wait, and the 257th receives 503 at once; a position freed by cancelling a wait can be reused at once.
- At most 128 large requests can wait. The 129th receives 503 at once, and decryption has not started.
- A decryption that has started occupies its slot until the operation actually ends. A request that has waited more than 2 seconds receives 503 before entering the inbox.

## Glossary

| Term | Meaning |
|---|---|
| KiB | 1024 bytes |
| Run | One run of an agent from start to end |
