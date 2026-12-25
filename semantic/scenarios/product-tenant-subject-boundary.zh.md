---
id: product-tenant-subject-boundary
title: 无用户subject的产品租户边界
proves: [DI-03]
edge: [服务接口：产品JWT不携带用户sub]
---

[English](product-tenant-subject-boundary.md) | 中文

<a id="given"></a>

## 前提

隔离 Store 已登记两个产品，各自持有私钥。产品 JWT 身份只有 issuer，不声明用户 sub 或部署身份。

<a id="when"></a>

## 经过

1. 同一产品用当前版本与 anywhere-engine audience 创建会话并向该产品原会话发送消息。
2. 另一产品向原会话发送消息；尝试向合法 JWT 添加 sub。
3. 不提供 principal，或把持久来源字典冒充已认证主体，访问认证创建者会话。

<a id="then"></a>

## 应该看到

- 同产品合法认证可访问自己的会话；另一产品不能越过产品创建归属。
- JWT 包含用户 sub 时拒绝；引擎不通过用户声明提供隔离或授信。
- 缺失认证主体或普通字典均不能访问已有认证创建者，拒绝不伪写来源或历史。

<a id="glossary"></a>

## 术语表

- 产品租户边界：按验签得到的 product_id 比较会话明确归属。
