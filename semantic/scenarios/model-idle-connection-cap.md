---
id: model-idle-connection-cap
title: An idle connection is kept at most 4 seconds, and a delivered request is not sent again
proves: [PV-12]
edge: [地基：空闲超过 4 秒且服务端已关闭 keep-alive]
---

# An idle connection is kept at most 4 seconds, and a delivered request is not sent again

English | [中文](model-idle-connection-cap.zh.md)

## Given

The model client keeps an idle connection at most 4 seconds. The server closes keep-alive after 5 seconds idle.

## When

1. After the first request completes, the idle time exceeds 4 seconds, the server has also closed the old connection, and the client sends again.
2. Two requests are sent back to back, with an idle shorter than 4 seconds in between.
3. In another case, the server has read all the bytes of the request and then closes the connection before any response.

## Then

- A request after more than 4 seconds idle goes on a new connection and completes (PV-12).
- Two back-to-back requests reuse the same connection (PV-12).
- A request that has been completely delivered is not sent a second time; this call fails, and the server sees this delivery only once (PV-12).

## Glossary

- **Idle connection**: a socket the pool keeps after one response has been fully read and before the next request begins.
