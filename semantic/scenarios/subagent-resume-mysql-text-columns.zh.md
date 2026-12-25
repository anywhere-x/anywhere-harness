---
id: subagent-resume-mysql-text-columns
title: MySQL 上续发子代理能读出定义名等文本列
proves: [SA-05]
edge: [地基：存储：MySQL 文本列的二进制排序规则]
---

[English](subagent-resume-mysql-text-columns.md) | 中文

<a id="given"></a>

## 前提

会话里已有一个存在的子代理，其父代理持有有效租约。部署使用 MySQL 存储；`view_agent.definition_name` 等文本列采用二进制排序规则（表默认 `utf8mb4_0900_bin`）。

<a id="when"></a>

## 经过

1. 父代理在一次执行中调用续发工具，目标为已存在的子代理。
2. 引擎读取该子代理的定义名、生效配置与权限来源，准备续发投递。

<a id="then"></a>

## 应该看到

- 读取成功，续发按正常流程进入判定与投递，不因文本列的协议类型报存储后端错误。
- 定义名按文本返回，与 SQLite、PostgreSQL 上的结果一致。
- 同一调用在三种存储上行为一致，不出现仅 MySQL 失败。
