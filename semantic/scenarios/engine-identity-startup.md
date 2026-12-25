---
id: engine-identity-startup
title: Starting without a deployment identity and using product authentication
proves: [DI-02, CF-13]
edge: [服务接口：旧部署配置或旧部署路由]
---

English | [中文](engine-identity-startup.zh.md)

## Given

The engine assembles an isolated Store by the closed startup configuration. The product public key and version belong to that Store; no deployment identity is configured or initialised.

## When

1. Start the engine directly on an empty database, register an isolated product, and request GET /v1/product-identity with a valid product JWT.
2. Reopen the same database and check the product id, public key, status and version again; check that the database has no deployment_identity table and no corresponding Store API.
3. Submit the old server.deployment_id configuration or access the old identity route.

## Then

- A new database needs no seed or deployment identity to construct the engine and authenticate the product, and the response has no deployment field.
- Reopening keeps the product id, public key, status and version, generating no replacement deployment identity at random and changing no history.
- The old deployment configuration is explicitly rejected, and the old GET /v1/deployment-identity returns 404; the transport public key revision and the master key logic are kept independently.

## Glossary

- Trusted startup: the process completes assembly by the explicit configuration before accepting externally, creating no business tenant credentials.
