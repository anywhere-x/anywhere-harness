---
id: auth-failures
title: Authentication failures: no key 401, a product key calling the device surface, a forged caller is invalid
proves: [SK-09, SK-10]
edge: [服务接口：产品面请求没带 JWT 或验签失败, 服务接口：请求体伪造 `caller`]
---

# Authentication failures: no key 401, a product key calling the device surface, a forged caller is invalid

English | [中文](auth-failures.zh.md)

## Given

Reproduce with a real engine process plus a scripted model service.

The product backend `product-a` holds the service key; the token of another device `dev-1` is used only for the device access surface.
`GET /healthz` is anonymously readable.

## When

1. A product-surface request carries no `Authorization` header: 401 `UNAUTHORIZED`, landing no row (SK-09).
2. Carry a key not in the configuration: likewise 401; read interfaces (timeline, context, subagent list)
   also require the key, and only `/healthz` is anonymous (SK-09).
3. Use the product key to call an address under the device's name (such as `/internal/devices/**`): `404` — the engine has no device inbound surface,
   a device is a controlled end that only answers the engine's requests and never calls the engine (DV-05); the device token is only the outbound credential
   carried when the engine connects to the device (SK-09), and appears in no inbound request.
4. Forge a `caller` field in the request body: invalid — the session id is still derived from the caller determined by the key,
   and carrying a wrong one does not change the identity (SK-09).
5. Over-limit request body: rejected as `INVALID_ARGUMENT`, landing no row; a timeline `limit` paging over the cap
   is likewise rejected (SK-10).

## Then

- Identity comes only from the service key in `Authorization: Bearer`; the product surface and the device surface each recognise their own
  (SK-09).
- A key is stored in the configuration only as a reference (CF-07); when a configuration reference cannot be resolved the service surface is still defended
  (fail-closed, SK-09).
- A rejected request produces no journal row and changes no state (SK-09, SK-10).

## Glossary

- **service key**: the one key the deployment configuration gives each product backend, the only identity credential of the product surface
  (SK-09).
- **device token**: the token the devices section of the deployment configuration gives each device, the only identity credential of the device access surface (SK-09).
