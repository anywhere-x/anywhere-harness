---
id: device-connector-observation-auth
title: A live connection does not bypass device operation and observation authorisation
proves: [DE-01, DE-06, DV-28]
edge: [服务接口：产品 JWT 到期、产品撤权或授权数据库不可用, 服务接口：已连通设备的控制或观察授权失效]
---

English | [中文](device-connector-observation-auth.zh.md)

## Given

The product host holds an authenticated reverse connection, the device Runtime is running a physical process, and the observation stream is open. The product JWT's natural expiry and the product's active revocation are two independent events; the device operation credential, local policy, resource ownership and MCP upstream authentication each exist separately.

## When

1. After the JWT expires, the existing connection sends a new operation carrying a valid current device authorisation; the product database stays available.
2. The product is then disabled or its key version changes, or the authorisation database cannot confirm the current state; the connection still has an observation stream and an unfinished process.
3. The client closes the observation stream, then attempts to continue reading the old stream and submits a new control request.

## Then

- A new connection needs ordinary current JWT authentication; an existing connection is not disconnected immediately because the JWT naturally expires, and the product authorisation is still subject to bounded re-verification (DE-01, DE-06).
- Revocation MUST stop subsequent operations; when the database is unavailable it fails closed. The device connection and the product identity cannot substitute for per-operation device authorisation, local policy and resource ownership (DE-06, DV-28).
- Observation batches go on re-verifying device authorisation; after authorisation is lost it MUST NOT read or control again. Closing an observation does not kill the physical process, and revocation does not pass an unknown outcome off as terminated (DE-06).
