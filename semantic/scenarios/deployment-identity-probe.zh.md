---
id: deployment-identity-probe
title: 首连产品probe只读版本且不能授业务权
proves: [DI-03, DI-04]
edge: [服务接口：首次连接缺少产品版本, 服务接口：产品probe用途、nonce或签名错误]
---

[English](deployment-identity-probe.md) | 中文

<a id="given"></a>

## 前提

调用方只有 URL、产品编号和私钥；产品当前版本可已轮换，不要求部署身份或用户 subject。

<a id="when"></a>

## 经过

1. 读取匿名传输公钥声明，签发六字段 product_identity_probe JWT，核对返回 product_id、probe_nonce、auth/key/revision。
2. 将 probe 送往普通业务认证，或用普通 JWT 调 probe；尝试错误 purpose、audience、nonce、寿命、签名和停用产品。
3. 普通轮换及安全恢复后重读当前产品版本；检查公开响应不带部署身份。

<a id="then"></a>

## 应该看到

- 合法 probe 只读当前真实产品事实，不生成 AuthPrincipal 或 accepted 来源，不猜初始化版本。
- 普通业务认证拒绝 probe；probe 拒绝普通 JWT、未知字段、错误用途/nonce/签名/寿命和停用产品。
- 发现新版本不修改旧请求，不自动重签或重放业务；普通轮换不撤销已接受来源，安全恢复仍撤销。
- 传输公钥 revision 只取 SPKI DER SHA256，响应没有 deployment_id 或 identity revision。

<a id="glossary"></a>

## 术语表

- 产品 probe：持有当前产品私钥者读取公开产品认证事实的短期专用证明。
