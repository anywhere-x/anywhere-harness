---
id: device-endpoint-dispatch-deadline
title: A cross-node dispatch respects the dispatch deadline
proves: [DE-05, DE-06]
edge: [服务接口：跨节点转发到达原派发截止]
---

English | [中文](device-endpoint-dispatch-deadline.zh.md)

## Given

The execution node accesses the device through the connection-holding node. The current connection and device identity are confirmed. Both operations carry the original dispatch deadline, and the device's own admission ticket is still valid.

## When

1. One operation is dispatched through the connection-holding node before the original deadline. The device channel subsequently loses the trusted operation receipt.
2. The other operation reaches the connection-holding node after the converted deadline. The execution node is still waiting for the forwarding receipt.

## Then

- The first is dispatched exactly once and closed out as `sent/unknown`. The device receives the original operation request.
- The second receives a paired `not_sent/not_executed` refuse-to-dispatch receipt from the connection-holding node. The device has not received this operation's request frame.

## Glossary

| Term | Meaning |
|---|---|
| dispatch deadline | The sending deadline the execution node originally gives, conservatively converted on forwarding to the connection-holding node's monotonic clock. |
