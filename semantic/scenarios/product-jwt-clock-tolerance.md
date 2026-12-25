---
id: product-jwt-clock-tolerance
title: The clock tolerance of the product JWT
proves: [DI-03]
edge: [服务接口：签发方时钟略快于存储时钟]
---

English | [中文](product-jwt-clock-tolerance.zh.md)

## Given

The product host and the engine storage run on different machines, with a clock skew of seconds. The product signs a business JWT on the spot by its local clock.

## When

1. Use the real product private key to issue a JWT whose iat is exactly the current storage time plus 2 seconds with all other claims legal, and call the business interface.
2. Use the same product to issue a legal JWT whose nbf is the storage time plus 30 seconds, and call the business interface.
3. Use a JWT whose iat is more than 60 seconds ahead of the storage clock, and a JWT whose exp has already expired, to call the business interface respectively.
4. Within the same cluster deployment, call continuously when the clock skew between the product host and each node is less than 60 seconds.

## Then

- A request whose iat or nbf is within 60 seconds ahead of the storage clock is handled as a normal request and is not rejected because of the clock skew.
- A JWT whose iat is more than 60 seconds ahead of the storage clock, or whose exp has already expired, is still rejected as an invalid credential.
- Every node of the cluster uses the same storage clock axis, the verification result is consistent, and it does not vary with where the request lands.
