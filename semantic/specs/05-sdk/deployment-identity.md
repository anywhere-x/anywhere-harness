---
title: Product identity and authentication
artifact: design
carrier: markdown
---

# Product identity and authentication

English | [中文](deployment-identity.zh.md)

The engine judges the caller by the product id and that product's public key. The URL is the connection entry the product chooses; the engine allocates or stores no deployment identity, and does not use a placeholder UUID, an empty identity, a public-key fingerprint or node_id in place of deployment identity. User isolation inside a product is the responsibility of ownership facts kept by the product. The machine fields are defined uniformly in [deployment-identity.schema.json](contracts/deployment-identity.schema.json); that file name and the absolute `$id` are existing document locators and do not mean that deployment identity fields or services still exist.

## Constraints

- **DI-01** Abolished.
- **DI-02** The product auth/key versions and the product record revision use native signed 64-bit integers in the range 1..9223372036854775807, output as positive decimal strings, and overflow is rejected. The default status=enabled and the three counters default to 1, declared by the single machine contract source. Existing product ids, owner, historical provenance and ledger ownership MUST NOT be guessed, dropped or migrated online because of the simplified design; the old precise provenance structure needs separate offline handling, and historical journal is not rewritten.
- **DI-03** Ordinary product authentication verifies RS256, non-empty iss=product_id, finite numeric iat/exp, 0<exp-iat<=300, aud being anywhere-engine or a string array containing it, the current product being enabled / its public key, and an exact match of the current Store's product_auth_version and product_key_version. iat and nbf are validated with a 60-second clock tolerance: a small skew between the issuing and the storing clock does not cause rejection; exp gets no tolerance. An ordinary JWT carries no user sub, deployment_id or purpose, and unknown claims are not accepted. After authentication the provenance is output from the verified snapshot, and the old version is not replaced by the current value. The read-only product_identity_probe of a first connection cannot produce an AuthPrincipal or business authorisation. Authentication ownership compares product_id only; product user fields do not enter engine authentication.
- **DI-04** product_revision is the only revision for concurrent CAS on the product record; a status change increments only revision, ordinary rotation increments key+revision, safe recovery increments auth+key+revision, none of them changes the product id or history, and none implicitly enables a disabled product. The existing dual expected auth/key fields continue to be strictly verified against current fact, and together with expected_product_revision decide the same atomic update; they do not constitute an additional state owner. An accepted source_principal is exactly the three items product_id/product_auth_version/product_key_version, keeping the original values and carrying no revision. Later accepted work only checks that the product exists and the original auth generation; disabling, ordinary rotation and JWT expiry do not revoke accepted, queued or internally derived work; safe recovery still revokes the old auth provenance. A new external request fully verifies the JWT's signature and validity, enabled and the current dual versions; a product observation long stream that has completed authentication only re-checks the current product's existence and enabled state and the original auth/key dual versions, re-verifying at the latest every 5000ms and checking before a business frame is written. The natural expiry of the original JWT does not close an established conversation or process-log observation connection and triggers neither re-issuance nor periodic reconnection; a new request after a disconnect re-verifies the signature and checks the validity. Connection re-check grants no new device execution right; ordinary device requests and standalone device observation credentials are still validated by their own contracts. A status change does not automatically cancel execution or kill device resources.

## Authentication and provenance

`AuthPrincipal(product_id, product_auth_version, product_key_version, issued_at, expires_at)` is established only by real signature verification. `source_principal()` outputs exactly three persistent provenance items, separate from the request config and the business origin; creation ownership is immutable, and execution provenance is updated only when a legitimate user input is read in. `validate_current_principal()` is used for new external requests and ordinary device admission, and includes the current JWT validity; the authorisation re-check of an established observation connection separately validates the current product status and the original dual versions, without re-verifying the expiry of that connection's original JWT. `validate_accepted_principal()` is used for accepted executions and their internal device dispatches; the three semantics MUST NOT substitute for one another.

A failed request authentication is rejected as `UNAUTHORIZED` (401). When the request is authenticated but the agent lacks a persistent call provenance, or a v11 device authorisation cannot be established, it is rejected as `FORBIDDEN` (403); the current request identity is not used to backfill the old provenance, and a missing resource authorisation provenance is not interpreted as a login expiry.

A session HTTP request always authenticates first, and re-verifies the real principal inside the acceptance transaction. A new session MUST have an authenticated product owner. Subagents are scheduled by the engine within the same session, and dispatch, follow-up send and takeover reuse the product provenance of the accepted work (SA-05, DI-04). When accessing a historical session, if there is no `creation_principal`, the authenticated product MUST be consistent with the recorded `state.product_id`. A historical record with no explicit product owner MUST be confirmed offline; the access request is treated as unauthorised, and the original creation fact is kept.

`sdk.product_auth.sign_jwt(private_key_pem, product_id, now=None, ttl_s=300, *, product_auth_version, product_key_version)` accepts no subject/deployment parameters; the complete identity of the JWT is the product issuer. `verify_jwt()` only validates the signature and static claims, and cannot replace the real-time status check of `authenticate_product(store, token)`. A database error MUST NOT become an anonymous allow or a cached allow.

## HTTP discovery

`GET /v1/transport-key` anonymously returns public_key_pem, algorithm, transport_key_revision, engine_api_version. transport_key_revision is the current public key's SPKI DER SHA256; it declares the transport public key version and is not an engine identity. The data upgrade of transport ciphertext and credential AAD is handled separately offline; this protocol does not guess old bindings.

`GET /v1/product-identity` accepts an ordinary product JWT or an explicit read-only probe. The ordinary response is product_id, product_auth_version, product_key_version, product_revision, engine_api_version, supported_transports, features, and optionally local_devices. The probe response additionally carries probe_nonce. The old route has no compatibility alias.

The first-connection probe claims are exactly six: iss, purpose=product_identity_probe, aud=anywhere-engine:identity-probe, nonce, iat, exp. It is signed with the current product private key RS256, the product MUST be enabled, and 0<exp-iat<=60; the nonce is at least 128 bit of random value, canonical unpadded base64url. A high-level call MUST check the returned nonce and the product id before adopting the current versions. The probe only proves that the holder of the current product private key can read the public authentication facts; it grants no session or device operation right. The service does not accept the old deployment probe, a user sub or extra fields.

## Store and concurrency

`product_put(product_id,name,public_key_pem)` only creates. `product_register_local()` creates in the shared admin transaction, or only rotates the key+revision of the current ID, keeping the name, status, auth and other facts. `product_rotate()`, `product_recover_key()`, `product_set_status()` compare the three expected counts in the same update, so that a concurrent disable and recovery cannot both claim success. Admin receipts and audit commit in the same transaction as the mutation, and no private key is stored.

## 异常和边界场景

> 本表为机器契约值（场景的 `edge:` 字段引用它），在 edge 契约迁入 `contracts/` 之前保持中文。表上方的章节与下方各节的正文是英文权威。

| 场景 | 应看到 |
|---|---|
| 无部署身份的新库启动 | 不建部署身份表即可装配引擎，旧seed明确拒绝。 |
| 普通轮换后旧请求与已 accepted 工作并存 | 旧key新请求拒绝，已接受来源不改写。 |
| 停用后已接受工作继续而安全恢复撤销 | 新外部拒绝；已接受/排队/派生继续；恢复后旧auth拒绝。 |
| CAS 冲突、整数溢出或事务回滚 | 单一revision保护完整记录，失败不留半更新。 |
| 首次连接缺少产品版本 | 专用probe只读当前版本，不猜1、不产生业务principal。 |
| 产品probe用途、nonce或签名错误 | 拒绝，不按普通JWT fallback授权。 |
| 产品JWT不携带用户sub | 产品issuer是租户身份，sub和deployment字段拒绝。 |
| 签发方时钟略快于存储时钟 | 60 秒内通过；超过拒绝；exp 过期仍拒绝。 |
| 无认证的 HTTP 请求修改会话 | 返回 401 `UNAUTHORIZED`，收件箱、创建事实和流水保持原样。 |
| 旧部署配置或旧部署路由 | 明确拒绝或404，不填假身份。 |

## Glossary

- Product id: the engine's only business tenant identity.
- Product record revision: the concurrent update watermark of the product record; it is not an execution provenance or a security revocation generation.
- auth generation: incremented only by explicit safe recovery, used to revoke old authentication and accepted provenance.
- Read-only probe: a dedicated way to prove ownership with the current product private key and read the public versions.
