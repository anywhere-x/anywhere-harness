---
id: product-registration-auth-boundaries
title: A single registration switch and key rotation under the same identity
proves: [CF-16, SK-09]
edge: [服务接口：轮换后用旧私钥签的 JWT, 服务接口：云端关闭产品注册]
---

# A single registration switch and key rotation under the same identity

English | [中文](product-registration-auth-boundaries.zh.md)

## Given

In the cloud, product registration is off by default. The local host explicitly opens registration and listens on the loopback address only.

## When

1. Request registration in the cloud; register a designated product ID locally.
2. Register again locally with the same ID, then simulate a lost response and register again with that ID.
3. Call the product interface with an old JWT and with a JWT signed by the newest private key; register that ID again after the product is disabled.

## Then

- Cloud registration returns `404 NOT_FOUND` and creates no product; locally no password or HTTPS is needed.
- Each success with the same ID delivers only that time's new private key, keeping the name, status, authorisations and history, and the old JWT is rejected; a disabled product is still disabled after registering.
- The newest private key authenticates an enabled product normally; concurrent registrations commit serially, producing neither multiple products with the same ID nor a half-updated state.

## Glossary

- Registration switch: the single explicit boolean declaration deciding whether local product registration and the cloud admin entry are open.
