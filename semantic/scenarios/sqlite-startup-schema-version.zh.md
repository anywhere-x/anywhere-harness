---
id: sqlite-startup-schema-version
title: SQLite 版本不匹配时报告实际和所需版本
proves: [CF-27]
---

[English](sqlite-startup-schema-version.md) | 中文

<a id="given"></a>

## 前提

本机引擎已经在隔离目录生成 SQLite 文件。测试为该文件写入一个不同的版本号。

<a id="when"></a>

## 经过

1. 使用原来的部署配置启动引擎。
2. 检查标准错误、退出状态和数据库字节。

<a id="then"></a>

## 应该看到

- 引擎在就绪前以非零状态退出。标准错误注明实际与所需的版本号，并提示使用兼容引擎或先备份再升级数据库。
- 诊断不包含数据库路径。数据库字节保持不变。
