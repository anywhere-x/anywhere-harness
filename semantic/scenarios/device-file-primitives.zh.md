---
id: device-file-primitives
title: 文件原语七项按设备系统账户执行
proves: [DV-16]
edge: [执行设备环境：写文件要求仅新建且目标名称已占用, 执行设备环境：符号链接指向数据根外，再经它读写, 执行设备环境：旧协议版本的设备（没有 mkdir / delete / move）]
---

[English](device-file-primitives.md) | 中文

<a id="given"></a>

## 前提

用真实设备进程的私有 IPC 和 HTTP 执行同一套临时文件操作。设备工作目录里有文件 `a.txt`（内容 `v1`）、目录 `d/` 与指向相邻目录的符号链接 `link`。相邻目录有文件 `neighbor.txt`。

<a id="when"></a>

## 经过

1. 普通覆盖 `a.txt` 为 `v2`，随后再次覆盖为 `v3`。检查写入回执的 `size`、`content_hash` 和 `modified_at`。
2. 对空闲名称发出两次并发 `create_new: true` 的写入。对已有的 `a.txt` 发出同模式写入。
3. `stat` 已存在文件并请求摘要，另查询一个不存在的路径。`list` 目录和普通文件。执行递归 `mkdir`、已存在目录的 `mkdir` 与将普通文件作为目录的 `mkdir`。
4. 执行 `delete` 现存目录和不存在的路径。执行 `move`，覆盖来源缺失、目标已存在和显式允许覆盖三种情况。
5. 通过绝对路径、相对路径 `../` 和 `link` 读写相邻目录。对 `missing/../new` 请求仅新建，对以 `/` 结尾的路径请求普通覆盖。连接一台真实声明低于最低协议版本的夹具。

<a id="then"></a>

## 应该看到

- 普通写入保留最后成功发布的完整字节，回执与各自发布的字节相符。并发仅新建只有一方成功，已有目标或竞争失败返回 `FILE_CONFLICT` 且保留原文件。
- 对 `missing/../new` 的仅新建返回 `PATH_NOT_FOUND`。以 `/` 结尾的写入返回 `NOT_A_FILE`。两种拒绝都保留原目录。
- `stat` 交回已存在文件的字节大小，并总是交回真实 `resolved_path`，不存在时 `exists: false`。`list` 普通文件返回 `NOT_A_DIRECTORY`，`mkdir` 遇普通文件返回 `PATH_EXISTS`。
- `delete` 据实交回 `deleted`，`move` 的来源缺失返回 `PATH_NOT_FOUND`，未授权覆盖时目标冲突返回 `PATH_EXISTS`。
- 工作目录只用于相对路径解释。相邻目录是否能访问由设备系统账户权限决定。旧协议连接被明确拒绝。
