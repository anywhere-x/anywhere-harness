---
id: sdk-client
title: TypeScript SDK：产品前后端经 SDK 走完整链路
proves: [SK-01, SK-03, SK-04, SK-05, SK-08, SK-09, SK-10, SV-01, SV-02, SV-03, DO-06, DO-07, DO-09]
edge: [服务接口：产品面请求没带 JWT 或验签失败, 服务接口：同一个阻塞重复答复, 服务接口：读一个 100 MiB 的文件不给 `length`]
---

# TypeScript SDK：产品前后端经 SDK 走完整链路

[English](sdk-client.md) | 中文

<a id="given"></a>

## 前提

产品后端持有产品服务密钥（SK-09），用 `@anywhere-x/engine-sdk` 的 `AnywhereClient` 接引擎；
产品前端不碰密钥，用 `@anywhere-x/engine-sdk/browser` 的数据层经产品后端的转发端点连引擎。
模型是 mock 服务（真实 HTTP），设备是本地设备（真实子进程）。

<a id="when"></a>

## 经过

1. 后端用 SDK 建会话：只给请求编号与主代理编号（不带消息与配置），产品提供稳定请求编号。同号同内容重试返回原 `created` 回执。
2. 后端用 SDK 发第一条消息（正文、图片与完整配置），收到 `accepted` 后订阅该代理的事件流。
3. 前端读取目标代理首屏，取最近的 Run 和观察游标。带游标订阅后，应用完整实时预览及随后收到的预览变化和已提交条目。
4. 前端断线后在请求体中传回该代理最后确认的观察游标。服务端补齐该位置之后的已提交变化。收到 `reset` 时重新读取该代理首屏，再从新游标订阅。
5. 后端用 SDK 按原编号撤回排队输入，并按观察到的 Run 编号停止主代理。
6. 后端用 SDK 批量 `files/stat`，再用 `files/read` 省略 `length` 读取前 16 MiB 与 `X-File-Size`。用 `files/write` 显式仅新建并核对同名冲突，再用 `exec` 运行命令并读取合并输出。
7. 后端故意不带密钥调一次：SDK 把 401 翻译成 `EngineError`，`code` 是错误码目录里的 `UNAUTHORIZED`；答复同一个阻塞两次，第一次拿到 `recorded`，第二次收到 `BLOCK_NOT_FOUND`。

<a id="then"></a>

## 应该看到

- 创建请求由产品指定 `request_id`，同号同内容重试保留原会话。输入回执回显受理编号（SK-01、SK-03）。
- 连接交付 `live_snapshot`、实时变化和 `update`。预览按条目身份更新，正式条目按其声明的 `replaces` 隐藏对应预览。只有已应用的提交帧推进观察游标（SV-03）。
- 历史按 Run 分页。分页和独立 Run 详情使用同一条目结构，实时提交按条目身份及版本合并（SV-02、SV-01）。
- 撤回回显原输入编号，停止回显目标 Run 编号，晚到的答复保留 `BLOCK_NOT_FOUND` 错误码（SK-04、SK-05、SK-08）。
- 设备批量操作逐项交回错误、分片读带总长、乐观锁冲突返回 `FILE_CONFLICT`（DO-06、DO-07、DO-09）。
- 错误一律是 `EngineError`，`code` 取自封闭目录；没带密钥是 `UNAUTHORIZED`（SK-09、SK-10）。

<a id="glossary"></a>

## 术语表

- 观察游标：客户端已确认的目标代理观察位置。
- 预览：在正式条目提交前用于显示当前进展的临时数据。
