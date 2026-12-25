---
id: product-registry
title: The product registration system - RSA issuance, JWT verification, rotation, old-key invalidation
proves: [CF-16]
edge: [地基：产品请求没带 JWT 签名或验签失败, 地基：产品轮换密钥后用旧私钥签名]
---

# The product registration system - RSA issuance, JWT verification, rotation, old-key invalidation

English | [中文](product-registry.zh.md)

## Given

Reproduced with a real engine process and a scripted model service. Engine side: `ProductRegistry` (in-memory form; the storage form lands in the products table).

## When

1. The product's first integration: register with `POST /v1/products`, and the engine generates an RSA-2048 key pair — **the private key is returned on the spot, that once only**, and the engine keeps the public key (CF-16).
2. Every request afterwards: the product signs a JWT with the private key (RS256, sub = product_code, with exp), and the engine identifies the caller by verifying the signature with the public key; the caller field in the request body is never a credential.
3. Rotation: `POST /v1/products/rotate-key` swaps in a new key pair, and the old private key is invalid at once (the public key is replaced, and an old signature no longer verifies); already sealed configuration ciphertext is unaffected (sealing uses the engine's master key, unrelated to the product key pair).

## Then

- A correctly signed JWT verifies, and the caller identity is returned.
- Expired, tampered, unsigned, alg confusion (none), missing sub/exp: all rejected.
- After rotation a request signed with the old private key gets 401; the new private key works normally.
- Isolation between products: A's private key signing B's sub does not verify.

## Glossary

- **Product key pair**: the RSA-2048 pair the engine issues at registration; the private key belongs to the product (returned once), and the engine stores the public key.
- **Product JWT**: the RS256 token signed with the product's private key; sub is the product_code, and exp is required.
