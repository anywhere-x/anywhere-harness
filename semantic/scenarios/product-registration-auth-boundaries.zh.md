---
id: product-registration-auth-boundaries
title: 单一注册开关与同身份密钥轮换
proves: [CF-16, SK-09]
edge: [服务接口：轮换后用旧私钥签的 JWT, 服务接口：云端关闭产品注册]
---

# 单一注册开关与同身份密钥轮换

[English](product-registration-auth-boundaries.md) | 中文

<a id="given"></a>

## 前提

云端默认关闭产品注册。本地宿主明确开放注册并只监听回环地址。

<a id="when"></a>

## 经过

1. 在云端请求注册；在本地注册指定产品 ID。
2. 本地使用相同 ID 再次注册，随后模拟响应丢失再以该 ID 注册。
3. 使用旧 JWT 与最新私钥签出的 JWT 调用产品接口；停用产品后再注册该 ID。

<a id="then"></a>

## 应该看到

- 云端注册返回 `404 NOT_FOUND`，不创建产品；本地无需口令或 HTTPS。
- 相同 ID 每次成功只交付当次新私钥，保留名称、状态、授权与历史，旧 JWT 拒绝；disabled 产品注册后仍 disabled。
- 最新私钥对 enabled 产品正常认证；并发注册串行提交，不产生多个同 ID 产品或半更新状态。

<a id="glossary"></a>

## 术语表

- 注册开关：唯一决定本地产品注册与云端管理员入口是否开放的明确布尔声明。
