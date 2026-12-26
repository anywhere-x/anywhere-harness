---
id: engine-runtime-launch
title: SDK 运行时启动宿主指定的 Rust 引擎
proves: [RT-01, RT-02, RT-04, RT-05, RT-06, RT-07, RT-08]
edge: [服务接口：子进程启动后超时没打就绪行, 服务接口：引擎启动即退（配置错、端口占用）, 服务接口：`stopEngine` 后 SIGTERM 超时, 服务接口：`stopEngine` 对已退出的进程, 服务接口：没给工作目录, 服务接口：`startEngine` 带了 `config` 又给了 `port` 参数, 服务接口：`config` 里有拼错的段名/端口名]
---

[English](engine-runtime-launch.md) | 中文

<a id="given"></a>

## 前提

产品安装了 `@anywhere-x/engine-runtime` 和 `@anywhere-x/engine-sdk`。POSIX 宿主单独交付 Rust 引擎可执行文件，未部署集群服务。

<a id="when"></a>

## 经过

1. 宿主把引擎可执行文件作为 `startEngine()` 的 `executablePath` 参数传入，省略 `dataDir` 和部署配置。收到就绪地址后通过 HTTP 创建会话、发消息和读时间线。
2. 请求停止，然后再次停止同一个子进程。另一次启动使用不响应 SIGTERM 的夹具，验证超时后的退出方式。
3. 分别尝试让真实 Rust 引擎遇到端口占用、让启动夹具不打印就绪行，观察启动失败。
4. 产品显式给出 `executablePath`，提供含 SQLite、进程内总线和本地产品注册开关的完整 `config`，并另给一个与配置不同的 `port`。再把段名 `components` 改错后尝试启动。

<a id="then"></a>

## 应该看到

- SDK 管理宿主提供的独立 Rust 子进程，产品通过实际就绪地址使用 HTTP 接口。npm 包内不含引擎。
- 默认单机形态使用 SQLite 与进程内总线，不连接集群服务。自动数据根在停止后清理。
- 就绪超时报告超时并结束子进程。启动即退报告退出状态，公开错误不包含原始 stderr 内容。
- 正常停止先发 SIGTERM，超时才强制终止。重复停止返回同一退出结果。
- 引擎读取写入数据根的配置，使用显式指定的端口，并在本地回环开放产品注册。配置错误时拒绝启动，报告退出状态。
