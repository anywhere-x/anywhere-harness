---
id: device-endpoint-preserve-address
title: The original endpoint address is preserved across reconnects
proves: [DE-02, DE-04]
edge: [服务接口：重连确认返回不同的 endpoint]
---

English | [中文](device-endpoint-preserve-address.zh.md)

## Given

The device has obtained an engine-allocated endpoint. The product saves it for business use. After a network interruption or an execution-end restart, the original address still points to that device.

## When

1. Disconnect and reconnect on the same run instance, checking that the connection layer brings back the original address.
2. Then start a new instance with the saved address. In each of these two reconnects, have the engine confirm another address of a legal format.
3. Re-establish the connection with the original address, and the engine confirms the original address.

## Then

- On an address mismatch the connection layer explicitly reports a protocol error, delivering no new address, accepting no operation and not falling back to first registration.
- Restoring the original address connects normally, and the new instance and the new connection generation require no change of address.
