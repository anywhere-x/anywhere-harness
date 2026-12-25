---
id: archive-child-target-rejected
title: 归档和取消归档拒绝指定子代理
proves: [AR-11]
edge: [地基：单独归档某个子代理]
---

[English](archive-child-target-rejected.md) | 中文

<a id="given"></a>

## 前提

产品有一个包含主代理和已结束子代理的会话。

<a id="when"></a>

## 经过

1. 产品提交归档请求，同时指定会话和子代理。
2. 产品正常归档整个会话，再提交带子代理的取消归档请求。
3. 产品取消整个会话的归档。

<a id="then"></a>

## 应该看到

- 两个带子代理的请求都被拒绝。
- 整会话的归档和取消归档均包括主代理和子代理。

<a id="glossary"></a>

## 术语表

- **整会话归档**同时处理同一会话里的全部代理。
