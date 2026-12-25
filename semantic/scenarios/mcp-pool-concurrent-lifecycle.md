---
id: mcp-pool-concurrent-lifecycle
title: Concurrent acquisition converges, and the idle lease reclaims
proves: [TL-24, TL-25]
edge: [工具与权限：同 Key 并发创建与使用方关闭, 工具与权限：120 秒空闲、获取续期与长请求]
---

English | [中文](mcp-pool-concurrent-lifecycle.zh.md)

## Given

For both HTTP and STDIO, creation, handshake, requests and resource close can be observed; the advance of time can be controlled by the test, and concurrent requests are interleaved through explicit synchronisation points.

## When

1. Several users acquire the same-Key resource for the first time at once, then interleave sending requests and close one of the users.
2. Acquire again when idle is close to 120 seconds; then check the resource at the original deadline, and check again after a new complete idle period.
3. Keep one request in flight on a new resource for more than 120 seconds, then end the request; repeat this with a success, a failure and a cancellation respectively.
4. Let the resource be reclaimed after a complete 120 seconds with no active, then acquire with the same Key.

## Then

- Concurrent same-Key acquisition creates only one resource and handshakes once, and each request's result goes to its own call; closing a user does not release the shared resource.
- Acquisition, request start and request end all renew, and the original deadline cannot reclaim a renewed resource early.
- An in-flight request over 120 seconds can still complete; success, failure and cancellation all end the active count, and a complete idle period is obtained again from the time of ending.
- Only continuous idleness reaching 120 seconds with active at zero closes the resource; after reclamation, acquiring with the same Key creates and handshakes a new resource, and does not return an old handle.
