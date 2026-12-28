---
id: device-search-hardening
title: 搜索原语的防护与结果质量：忽略目录、双层超时、行级命中与部分性声明
proves: [DV-22, DV-16, DV-02]
edge: [执行设备环境：搜索原语在巨型树与灾难 pattern 下的有界返回]
---

# 搜索原语的防护与结果质量

[English](device-search-hardening.md) | 中文

<a id="given"></a>

## 前提

用一个真实引擎进程加脚本化模型服务复现。设备层搜索（search / glob）面对三类真实风险：误扫巨型树（用户主目录、node_modules 深海）、灾难性回溯 pattern 占死线程、超大文件与超长行拖垮扫描与模型上下文。

<a id="when"></a>

## 经过

1. 遍历是对树的一次显式走查：每个目录的条目经持有的目录句柄一次读出、排序后逐个访问；读条目时、访问每个子项前、匹配每行前检查总预算与取消标志，pattern 无匹配时在巨型树上仍然每过一个条目就过一次检查点。
2. 噪声目录（node_modules/.git/dist 等）与搜索根内 `.gitignore` 的目录模式在遍历时 prune；显式把起点设在被忽略目录内时仍搜该根——忽略是性能优化不是访问边界（DV-16）。
3. 双层防护正交：单文件无进展窗口（10 秒，在每次 64 KiB 读取和每次行匹配上计时；超出是 `RESOURCE_EXHAUSTED` 设备故障，结局 `failed`）与总扫描预算（30 秒 wall-clock，超限**不报错**、返回部分结果并置 `budget_exceeded`）。行级检查点发现预算已花完或调用方已取消时，就在那里停下并置 `budget_exceeded`。
4. 正则表达式由 Rust 的 `regex` 引擎编译、用有限自动机匹配，不存在会失控的回溯；有界的是编译体积，在扫描开始前判定——编译出的程序超过 1 MiB 按 `INVALID_ARGUMENT` 拒绝，pattern 超过 4096 字节同样拒绝。压在完整确定性自动机上的那条界（512 KiB）不拒绝任何东西：超过它引擎就改跑惰性自动机。超长行（超过 2048 字符）在匹配前截断，命中行带 ` [line truncated]`。
5. 超过 10 MB 的文件跳过并记入 `skipped_oversized`；命中行超长截断加标记；命中条数达 `max_matches` 截断置 `truncated`。
6. 扫描在设备的操作 worker 里运行，是设备其他文件操作旁的一个排队操作；被取消或超预算的扫描在下一个检查点结束，交回到那一刻收集到的结果。

<a id="then"></a>

## 应该看到

- 命中带行号与行内容（`{path, line_number, line}`），路径相对搜索起点。
- 预算耗尽时结果带 `budget_exceeded: true` 且不抛错——调用方（工具层）把部分性转告模型，提示缩小范围重试，模型不会把"部分无命中"误读成"确实无命中"。
- 文件或表达式 10 秒无进展时，操作以设备故障 `RESOURCE_EXHAUSTED` 收尾（结局 `failed`；不返回部分结果）；合法慢搜索由总预算收口（部分返回语义）。编译体积过大的 pattern 在读任何东西之前按 `INVALID_ARGUMENT` 拒绝。
- 响应是带部分性声明的对象（`matches`/`paths`、`truncated`、`budget_exceeded`，search 另有 `skipped_oversized`）；缺字段按 `DEVICE_PROTOCOL_VIOLATION` 拒绝，不静默当全量。
