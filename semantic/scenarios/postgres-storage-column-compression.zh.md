---
id: postgres-storage-column-compression
title: PostgreSQL 初始化按列声明 LZ4 并保留已有数据
proves: [AR-17]
edge: [地基：PostgreSQL 创建大文本列或触发存储回收]
---

[English](postgres-storage-column-compression.md) | 中文

<a id="given"></a>

## 前提

使用独立的 PostgreSQL 测试存储。运行建表和重复初始化的数据库构建支持 LZ4，已有库保存着一条流水。

<a id="when"></a>

## 经过

1. 初始化新库，核对流水、时间线、上下文、运行步骤恢复视图、收件箱正文、跨代理投递内容与代理状态的列压缩声明。
2. 写入包含空字符和多字节 Unicode 的长收件箱正文，以及一份 gzip 归档字节，随后读回。
3. 在列仍使用旧压缩声明的已有库上重复初始化，再检查流水内容和表的物理文件标识。

<a id="then"></a>

## 应该看到

- 新库指定列均显式声明 LZ4。长收件箱正文实际使用 LZ4，读回的 UTF-8 字节与写入时完全一致。
- gzip 归档字节列沿用数据库的默认列压缩声明，读回的 gzip 字节与写入时完全一致。
- 已有库的列压缩声明、流水内容和表的物理文件标识保持原样。

<a id="glossary"></a>

## 术语表

- LZ4：PostgreSQL 支持的一种列压缩算法。
- 表的物理文件标识：PostgreSQL 识别表当前存储文件的编号，可用于检查初始化有没有重写表。
