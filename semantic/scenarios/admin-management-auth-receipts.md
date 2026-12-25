---
id: admin-management-auth-receipts
title: Authentication and receipts of admin management
proves: [AM-01, AM-02, AM-03, AM-04, AM-05]
edge: [服务接口：无初始口令的新库或明确空 hash, 服务接口：初始会话请求管理动作, 服务接口：正式密码后改 env, 服务接口：明确离线空 hash 重启, 服务接口：错 TLS、Origin、CSRF、过期或产品凭证, 服务接口：声明 allow_insecure_http 后的明文内网访问, 服务接口：并发 mutation、丢响应、审计失败]
---

English | [中文](admin-management-auth-receipts.zh.md)

## Given

The test uses only a temporary SQLite or a dedicated PostgreSQL schema, operations provide the initial password, and startup automatically creates the unique admin account.

## When

1. Log in with the initial password, attempt product management, then set a formal password, log in again and verify the old initial password is invalid; change the env and check the formal password is unchanged.
2. In the isolated Store simulate a shutdown with offline clearing of password_hash to NULL or the empty string, start the reset, and check the old session is invalid; a missing password and a database exception are not treated as a reset.
3. Verify TLS/Origin/CSRF, expiry, rate limiting and product credential isolation; concurrent creation and retry with the original request_id.
4. Enable/disable, recovery and ordinary rotation use explicit revision/auth/key CAS; simulate receipt and audit failures, and read the paged results.

## Then

- The initial password can only set a formal password, and admin actions are rejected; the formal password stores only a salted scrypt verifier, after setting it the initial password and old sessions are invalid, and env does not override the formal password.
- Both explicit empty-hash resets keep the account identity and revoke old sessions; a missing configuration or a DB exception does not reset.
- Admin credentials, product private keys and cookie/CSRF are independent, and the security boundary and shared rate limiting take effect.
- The same request creates only one product and only the first response has the private key, different content conflicts; the revision CAS has one winner, ordinary rotation changes no auth, and safe recovery enables no disabled product.
- A receipt or audit failure rolls back as a whole, and the redacted pages contain no secrets.

## Glossary

- restricted password setup: the only promotable operation after initial-password authentication.
