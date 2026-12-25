---
id: mcp-pool-http-effective-key
title: HTTP 按解封归一后的连接参数匹配
proves: [TL-22]
edge: [工具与权限：HTTP headers 归一、密钥重封存与业务上下文变化]
---

[English](mcp-pool-http-effective-key.md) | 中文

<a id="given"></a>

## 前提

HTTP MCP 连接可观察初始化次数；同一个密钥可以封成不同密文信封。每次调用可读取自己的业务上下文。

<a id="when"></a>

## 经过

1. 用不同对象键顺序与 HTTP 头名大小写声明相同 headers，并把同一密钥重新封存后调用。
2. 在连接参数不变时修改工具源 name 和业务 meta，并在省略 timeout 与其等效缺省值间切换。
3. 分别修改实际 URL、头值、解封后的密钥与生效 timeout，再调用。

<a id="then"></a>

## 应该看到

- 头名大小写、对象顺序、密钥重封存及等效缺省值不增加连接；name 和 meta 不改变 HTTP 匹配。
- 每次请求携带本次声明的业务 meta，HTTP 头值保持原义；不会沿用创建连接时的业务上下文。
- URL、头值、真实密钥或 timeout 实际改变均取得不同连接；Key 和解封值不出现在普通响应或日志。
