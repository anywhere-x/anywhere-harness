---
id: device-endpoint-shared-access
title: Two products use a WS device by their own engine identity and the same device token
proves: [DE-05, DE-06, DO-02, DV-28, DV-35]
edge: [服务接口：两个产品用不同设备引用访问同一 endpoint]
---

English | [中文](device-endpoint-shared-access.zh.md)

## Given

Products A and B have both passed engine authentication. A reverse WS device is online, and the two products point at its endpoint with different references in their own configurations.

## When

1. A and B each carry a valid device token and query the same device's capabilities.
2. B keeps the endpoint unchanged and queries with a wrong device token.
3. B's current product credential is revoked; B sends a request again with the original credential, and A goes on accessing.

## Then

- The two legitimate queries reach the same running instance, and what the device receives is each calling product's own authorisation context.
- The device does not deliver capabilities to a wrong token. B's old product credential can no longer dispatch, and A can still use the original connection.
