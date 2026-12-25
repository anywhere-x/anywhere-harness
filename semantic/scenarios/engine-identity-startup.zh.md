---
id: engine-identity-startup
title: 无部署身份启动并使用产品认证
proves: [DI-02, CF-13]
edge: [服务接口：旧部署配置或旧部署路由]
---

[English](engine-identity-startup.md) | 中文

<a id="given"></a>

## 前提

引擎按封闭启动配置装配隔离 Store。产品公钥与版本属于该 Store；不配置或初始化部署身份。

<a id="when"></a>

## 经过

1. 直接启动空库引擎，登记隔离产品并以有效产品 JWT 请求 GET /v1/product-identity。
2. 重开相同库，再次核对产品编号、公钥、状态和版本；检查数据库没有 deployment_identity 表及对应 Store API。
3. 提交旧 server.deployment_id 配置或访问旧身份路由。

<a id="then"></a>

## 应该看到

- 新库无需 seed 或部署身份即可构造引擎并认证产品，响应没有部署字段。
- 重开保留产品编号、公钥、状态与版本，不随机生成替代部署身份、不改历史。
- 旧部署配置明确拒绝，旧 GET /v1/deployment-identity 返回 404；传输公钥 revision 和主密钥逻辑独立保留。

<a id="glossary"></a>

## 术语表

- 受信启动：进程对外受理前按明确配置完成装配，不创建业务租户凭据。
