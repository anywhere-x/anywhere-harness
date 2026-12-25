---
id: deployment-identity-probe
title: The deployment-identity probe
proves: [DI-03, DI-04]
edge: [服务接口：首次连接缺少产品版本, 服务接口：产品probe用途、nonce或签名错误]
---

English | [中文](deployment-identity-probe.zh.md)

## Given

The caller has only a URL, a product id and a private key; the product's current version may already have been rotated, and no deployment identity or user subject is required.

## When

1. Read the anonymous transport public key declaration, issue a six-field product_identity_probe JWT, and check the returned product_id, probe_nonce, auth/key/revision.
2. Send the probe to ordinary business authentication, or call the probe with an ordinary JWT; try a wrong purpose, audience, nonce, lifetime, signature and a disabled product.
3. Reread the current product version after an ordinary rotation and a safe recovery; check that the public response carries no deployment identity.

## Then

- A legitimate probe reads only the current real product facts, generates no AuthPrincipal or accepted source, and guesses no initial version.
- Ordinary business authentication rejects the probe; the probe rejects an ordinary JWT, unknown fields, a wrong purpose/nonce/signature/lifetime and a disabled product.
- Discovering a new version modifies no old request and automatically re-signs or replays no business; an ordinary rotation does not revoke accepted sources, and a safe recovery still revokes.
- The transport public key revision takes only the SPKI DER SHA256, and the response has no deployment_id or identity revision.

## Glossary

- product probe: a short-lived dedicated proof by which the holder of the current product private key reads the public product authentication facts.
