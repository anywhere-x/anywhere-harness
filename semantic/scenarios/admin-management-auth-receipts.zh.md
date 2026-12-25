---
id: admin-management-auth-receipts
title: 自动管理员受限设密、独立认证与一次性私钥交付
proves: [AM-01, AM-02, AM-03, AM-04, AM-05]
edge: [服务接口：无初始口令的新库或明确空 hash, 服务接口：初始会话请求管理动作, 服务接口：正式密码后改 env, 服务接口：明确离线空 hash 重启, 服务接口：错 TLS、Origin、CSRF、过期或产品凭证, 服务接口：声明 allow_insecure_http 后的明文内网访问, 服务接口：并发 mutation、丢响应、审计失败]
---

[English](admin-management-auth-receipts.md) | 中文

<a id="given"></a>

## 前提

测试仅使用临时 SQLite 或专属 PostgreSQL schema，运维提供初始口令，启动自动创建唯一 admin 账号。

<a id="when"></a>

## 经过

1. 初始口令登录，尝试产品管理，再设置正式密码、重新登录并验证旧初始口令失效；改 env 后检查正式密码不变。
2. 在隔离 Store 模拟停机离线将 password_hash 清为 NULL 或空字符串，启动重置，检查旧 session 失效；缺口令和数据库异常不作为重置。
3. 核验 TLS/Origin/CSRF、期限、限速与产品凭证隔离；并发创建及原 request_id 重试。
4. 启停、恢复与普通轮换使用显式 revision/auth/key CAS；模拟回执和审计失败，读取分页结果。

<a id="then"></a>

## 应该看到

- 初始口令只可设置正式密码，管理动作拒绝；正式密码只存带盐 scrypt verifier，设置后初始口令与旧会话失效，env 不覆盖正式密码。
- 两种明确空 hash 重置都保留账号身份并撤销旧会话；缺配置、DB异常不重置。
- 管理员凭据、产品私钥、cookie/CSRF独立，安全边界与共享限速生效。
- 同请求只创建一个产品且仅首次响应有私钥，异内容冲突；revision CAS 单赢家，普通轮换不改auth，安全恢复不启用disabled。
- 回执或审计失败整体回滚，脱敏分页无秘密。

<a id="glossary"></a>

## 术语表

- 受限设密：初始口令认证后的唯一可提升操作。
