---
id: device-entry-files
title: 文件入口的逐项结果、范围与原子发布
proves: [DO-06, DO-07, DO-08]
edge: [服务接口：`files/stat` 一批里有一项不存在, 服务接口：读一个 100 MiB 的文件不给 `length`, 服务接口：普通保存与仅新建遇到已有文件, 服务接口：删除数据根]
---

[English](device-entry-files.md) | 中文

<a id="given"></a>

## 前提

调用方持有真实引擎测试实例的产品密钥，使用配置指向一个有 `big.bin`（100 MiB）、`note.txt` 和 `d/` 的临时设备目录。

<a id="when"></a>

## 经过

1. 批量 `files/stat` 查询 `note.txt`、不存在的文件及相邻目录路径。
2. `files/read` 读取 `big.bin`，省略 `length`。另以 `files/read` 读取目录 `d/`。
3. 另一调用先写 `note.txt`。随后提交普通保存，再对同一名称提交显式仅新建。
4. 通过 multipart `files/write` 提交 `meta` 和原始字节 `content`，写入尚不存在的父目录。
5. 执行 `files/mkdir`、`files/delete` 与 `files/move`，使用已存在、原本不存在和入口保留的数据根三种路径。

<a id="then"></a>

## 应该看到

- 批量 `stat` 按输入顺序逐项返回，单项缺失有独立的 `exists: false` 和真实解析路径（DO-06）。
- 省略长度时返回前 16 MiB，`X-File-Size` 仍为 100 MiB，读取目录返回 `NOT_A_FILE`（DO-06）。
- 普通保存发布完整字节，显式仅新建冲突保留原文件。新父目录由设备创建。`size`、`content_hash` 和 `modified_at` 来自成功写入回执（DO-07、DV-16）。
- 目录操作准确报告已存在或缺失。产品入口按 DO-08 处理删除数据根的请求。
