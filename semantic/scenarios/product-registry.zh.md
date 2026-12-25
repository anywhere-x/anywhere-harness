---
id: product-registry
title: 产品注册体系：RSA 颁发、JWT 验签、轮换、旧钥失效
proves: [CF-16]
edge: [地基：产品请求没带 JWT 签名或验签失败, 地基：产品轮换密钥后用旧私钥签名]
---

# 产品注册体系：RSA 颁发、JWT 验签、轮换、旧钥失效

[English](product-registry.md) | 中文

<a id="given"></a>

## 前提

用一个真实引擎进程加脚本化模型服务复现。引擎侧 `ProductRegistry`
（内存形态；存储形态落 products 表）。

<a id="when"></a>

## 经过

1. 产品首次接入：`POST /v1/products` 注册，引擎生成 RSA-2048 密钥对——
   **私钥当场返回、只此一次**，公钥引擎留底（CF-16）。
2. 之后每个请求：产品用私钥签 JWT（RS256，sub = product_code，带 exp），
   引擎用公钥验签识别调用方；请求体里的 caller 字段从来不是凭证。
3. 轮换：`POST /v1/products/rotate-key` 换新密钥对，旧私钥立即失效
   （公钥被替换，旧签名验不过）；已封存的配置密文不受影响（封存用引擎
   主密钥，与产品密钥对无关）。

<a id="then"></a>

## 应该看到

- 签名正确的 JWT 验签通过，返回调用方身份。
- 过期、篡改、无签名、alg 混淆（none）、缺 sub/exp：一律拒绝。
- 轮换后旧私钥签的请求 401，新私钥正常。
- 产品之间隔离：A 的私钥签 B 的 sub 验不过。

<a id="glossary"></a>

## 术语表

- **产品密钥对**：注册时引擎颁发的 RSA-2048 对；私钥归产品（只返一次），
  公钥引擎存库。
- **产品 JWT**：产品私钥签的 RS256 令牌；sub 是 product_code，exp 必填。
