---
id: deployment-identity-auth-provenance
title: 产品记录CAS与已接受来源的安全代际
proves: [DI-02, DI-03, DI-04]
edge: [服务接口：无部署身份的新库启动, 服务接口：普通轮换后旧请求与已 accepted 工作并存, 服务接口：停用后已接受工作继续而安全恢复撤销, 服务接口：CAS 冲突、整数溢出或事务回滚]
---

[English](deployment-identity-auth-provenance.md) | 中文

<a id="given"></a>

## 前提

隔离 Store 已登记产品公钥、status、auth/key 版本与产品记录 revision，不创建部署身份。

<a id="when"></a>

## 经过

1. 直接启动空库引擎，检查没有部署身份表、seed 或初始化接口；以产品 issuer 和新 audience 认证。
2. 保存一次合法请求的三项已接受来源，然后普通轮换、停用和重新启用。
3. 使用旧 key 请求新的外部 API，同时按原已接受、排队和内部派生来源检查继续工作。
4. 执行安全恢复，再检查旧来源；并发记录 CAS，模拟计数上限和事务回滚。

<a id="then"></a>

## 应该看到

- 无部署身份即可启动；JWT 不接受 deployment_id、sub、旧 audience 或未知 claim。
- 普通轮换仅改变 key/revision，停用仅改变 revision；新外部请求核对 enabled 和当前 key/auth，已接受来源保持原值并继续。
- 安全恢复同时递增 auth/key/revision，旧 auth 已接受来源失效，disabled 不被隐式启用。
- 同一 revision 并发只有一个 CAS 胜者；冲突、溢出和回滚不留下半次变更，公开计数均为正十进字符串。

<a id="glossary"></a>

## 术语表

- 已接受来源：受理时保存的 product_id/auth/key 三项事实。
