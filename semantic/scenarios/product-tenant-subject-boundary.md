---
id: product-tenant-subject-boundary
title: The product tenant and subject boundary
proves: [DI-03]
edge: [服务接口：产品JWT不携带用户sub]
---

English | [中文](product-tenant-subject-boundary.zh.md)

## Given

The isolated Store has registered two products, each holding its own private key. The product JWT identity has only the issuer, declaring no user sub or deployment identity.

## When

1. The same product uses the current version and the anywhere-engine audience to create a session and sends a message to that product's original session.
2. The other product sends a message to the original session; attempt to add a sub to a legitimate JWT.
3. Provide no principal, or pass a persistent source dictionary off as an authenticated subject, to access the authenticated-creator session.

## Then

- Legitimate authentication of the same product can access its own session; the other product cannot cross the product's creation ownership.
- A JWT containing a user sub is rejected; the engine provides neither isolation nor trust through a user claim.
- Neither a missing authentication subject nor an ordinary dictionary can access an existing authenticated creator, and the rejection forges no source or history.

## Glossary

- Product tenant boundary: comparing a session's explicit ownership by the product_id obtained from signature verification.
