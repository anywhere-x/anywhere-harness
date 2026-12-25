---
id: mcp-package-version-path
title: STDIO MCP 程序包按版本路径落一份，存在就用、缺了才搬
proves: [TL-34, DV-14]
edge: [工具与权限：程序包版本路径已存在, 工具与权限：程序包版本路径明确缺失, 工具与权限：package 的 version 为空串或非法路径段, 工具与权限：产品换程序包 version]
---

# STDIO MCP 程序包按版本路径落一份，存在就用、缺了才搬

[English](mcp-package-version-path.md) | 中文

<a id="given"></a>

## 前提

用一个真实引擎进程加脚本化模型服务复现。

会话 `s-mcp-pkg` 有两台设备：`dev-run`（当前执行设备，数据根 `/data/run`）与
`dev-src`（程序包所在设备）。产品在 MCP 配置里声明一个 STDIO 源 `pkg-tool`：
命令 `./server`，程序包 `package: {name: "fixture", device: "dev-src",
path: "/packages/fixture", version: "rev-1"}`。`/packages/fixture` 里有一个可执行
文件 `server` 和一个空目录 `empty`。执行设备的 `assets/mcp/` 起初是空的。

执行设备按 DV-02 承诺 STDIO MCP，接受调用方声明的启动目录。

<a id="when"></a>

## 经过

1. 模型第一次调 `pkg-tool` 的工具。引擎先向执行设备查
   `/data/run/assets/mcp/fixture/rev-1`：不存在。
2. 引擎让 `dev-src` 打包 `/packages/fixture`，让 `dev-run` 把包落到
   完整相对路径 `assets/mcp/fixture/rev-1`（布局由引擎声明，设备只认相对路径），
   拿到落地路径后以它为工作目录
   启动 `./server`，完成初始化与工具清单。
3. 新开一个会话，同样的配置再调一次同一个工具。引擎再查
   `assets/mcp/fixture/rev-1`：这次存在且是目录。
4. 产品把 version 换成 `rev-2` 重新下发，再调一次。`assets/mcp/fixture/rev-2`
   不存在；同步后旧目录 `rev-1` 还在。
5. 产品先后下发 version 为空串 `""`、含路径分隔符 `rev/2`、单独一个点 `.`
   的配置各试一次。
6. 在执行设备的应答链上做一次故障注入：资产落地实际成功，但交回的路径指向
   别的目录。再调一次（换一个尚未同步的 version）。
7. 在版本路径上预先放一个普通文件（不是目录），再调一次。

<a id="then"></a>

## 应该看到

- 第一次：`dev-src` 上一次资产打包，`dev-run` 上一次资产落地，落地的资产名是
  完整相对路径 `assets/mcp/fixture/rev-1`，交回的路径恰好是 `/data/run/assets/mcp/fixture/rev-1`；程序
  在这个目录里启动，工具正常返回。启动参数里的 `package` 是
  `{name: "fixture", version: "rev-1"}`，不带包内容的哈希（TL-34）。
- 第二次（新会话）：没有资产打包，也没有资产落地；引擎只查了一次版本路径，
  就把已有目录当工作目录启动。任何会话、任何节点都走同一条路径，引擎不保存
  同步记录（TL-34）。
- 换 version：`fixture/rev-2` 被同步一份并用于启动；`rev-1` 目录原样保留，
  里面的内容不变（TL-34、DV-14）。
- version 非法：在装载配置时拒绝，这个 MCP 源记为 `mcp_bad_declaration`，
  不向任何设备发查询、搬运或启动请求，会话里其他工具不受影响（TL-34）。
- 落地回执指向别的路径：引擎不认这份回执，这次调用以 `DEVICE_PROTOCOL_VIOLATION`
  失败，不在那个路径上启动程序（TL-34）。
- 版本路径被普通文件占着：这次调用以 `NOT_A_DIRECTORY` 失败，不把文件当工作
  目录启动，也不覆盖它（TL-34）。
- 落地回执带回包字节的 SHA-256，引擎只用它核对这次搬运是否完整；它不进入启动
  授权，也不参与实例匹配（TL-34、TL-23）。

<a id="glossary"></a>

## 术语表

- **程序包**：STDIO MCP 配置里 `package` 声明的源设备程序目录，按版本路径搬到
  运行设备后启动（TL-34）。
- **版本路径**：程序包副本在运行设备数据根下的固定位置
  `assets/mcp/<程序包名>/<版本>/`；存在就用，明确不存在才同步（TL-34、DV-14）。
- **运行设备**：实际启动 STDIO MCP 程序的那台设备，它的数据根存放程序包副本。
- **同步**：把源设备的程序目录打包、传到运行设备并落到版本路径的一次过程。
