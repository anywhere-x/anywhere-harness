---
id: deployment-identity-auth-provenance
title: The authentication provenance of deployment identity
proves: [DI-02, DI-03, DI-04]
edge: [服务接口：无部署身份的新库启动, 服务接口：普通轮换后旧请求与已 accepted 工作并存, 服务接口：停用后已接受工作继续而安全恢复撤销, 服务接口：CAS 冲突、整数溢出或事务回滚]
---

English | [中文](deployment-identity-auth-provenance.zh.md)

## Given

The isolated Store has registered the product's public key, status, auth/key versions and product record revision, creating no deployment identity.

## When

1. Start an empty-database engine directly, checking that there is no deployment identity table, seed or initialisation interface; authenticate with the product issuer and the new audience.
2. Save the three accepted-source items of one legitimate request, then do an ordinary rotation, a disable and a re-enable.
3. Use the old key to request a new external API, while checking by the original accepted, queued and internally derived sources that work continues.
4. Perform a safe recovery, then check the old sources; concurrently record a CAS, simulating the counter ceiling and a transaction rollback.

## Then

- Startup works without deployment identity; the JWT accepts no deployment_id, sub, old audience or unknown claim.
- An ordinary rotation changes only key/revision, and a disable changes only revision; new external requests check enabled and the current key/auth, and accepted sources keep their original values and continue.
- A safe recovery increments auth/key/revision together, the old auth's accepted sources are invalidated, and disabled is not implicitly enabled.
- Of concurrent CASes at the same revision only one wins; a conflict, overflow and rollback leave no half change, and the public counters are all positive decimal strings.

## Glossary

- accepted source: the three product_id/auth/key facts saved at acceptance.
