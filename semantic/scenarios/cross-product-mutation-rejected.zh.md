---
id: cross-product-mutation-rejected
title: 跨产品会话修改被拒绝且不落事实
proves: [SK-09, SK-10]
---

# 跨产品会话修改被拒绝且不落事实

[English](cross-product-mutation-rejected.md) | 中文

> 没有它，任何持有效产品凭据的调用者都能中断、撤回、回答、回滚或归档别人的会话。

<a id="given"></a>

## 前提

- 引擎登记产品 A、B 两个产品，各有合法密钥；A 的会话经真实 HTTP 创建且归属 A。
- 目标为 9 个 `/v1/sessions/*` mutation：stop、stop_subagent、withdraw、resolve、approve、rewind、archive、unarchive、processes/abandon。

<a id="when"></a>

## 经过

1. 产品 B 持自己的合法 JWT 调用上述 9 个端点，目标为 A 的会话。
2. 产品 B 在请求体里伪造 `caller=A` 再调用。
3. 同产品 A 调用作为对照。

<a id="then"></a>

## 应该看到

- 跨产品调用一律被拒绝（403 FORBIDDEN 或目标不可见），不产生流水行、不改变 inbox、视图、archive_block、background_process、cross_agent_delivery 等任何持久事实（SK-09）。
- 伪造 `caller` 不能改变以 JWT 认证为权威来源的归属判断（SK-09）。
- 同产品调用按原规则成功并落正常事实（SK-10）。
- 被拒绝的请求不落任何行、不改任何状态（SK-09、SK-10）。

<a id="glossary"></a>

## 术语表

- 产品归属：会话由创建时的认证产品声明，作为唯一权威归属。
- 跨产品修改：产品 ID 与目标会话权威归属不一致的 mutation。
