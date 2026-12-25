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

1. 遍历用 `os.walk` 驱动，目录层与条目粒度检查总预算与取消标志；`rglob`/`iglob` 只在产出匹配时交还控制权，无匹配 pattern 在巨型树上检查点永不触发，故弃用。
2. 噪声目录（node_modules/.git/dist 等）与搜索根内 `.gitignore` 的目录模式在遍历时 prune；显式把起点设在被忽略目录内时仍搜该根——忽略是性能优化不是访问边界（DV-16）。
3. 双层防护正交：单文件无进展超时（10 秒，按文件进展重置，行粒度检查，灾难性回溯抛 `SearchTimeoutError` 报错）与总扫描预算（30 秒 wall-clock，超限**不报错**、返回部分结果并置 `budget_exceeded`）。行级检查点先查总预算再查单文件窗口。
4. 超长行（>2048 字符）先截断再匹配：单行 C 级回溯持 GIL，行间检查点在 `re.search` 返回前没机会跑（28 个 a 的回溯就要 9 秒+），截断把回溯输入压到有界。
5. 超过 10 MB 的文件跳过并记入 `skipped_oversized`；命中行超长截断加标记；命中条数达 `max_matches` 截断置 `truncated`。
6. 扫描跑在专用线程池（与通用 `to_thread` 池隔离）；调用方取消时置位共享事件，扫描线程在下一个检查点自行退出。

<a id="then"></a>

## 应该看到

- 命中带行号与行内容（`{path, line_number, line}`），路径相对搜索起点。
- 预算耗尽时结果带 `budget_exceeded: true` 且不抛错——调用方（工具层）把部分性转告模型，提示缩小范围重试，模型不会把"部分无命中"误读成"确实无命中"。
- 灾难 pattern 在单文件窗口内抛 `SearchTimeoutError`（pattern 有问题，报错语义）；合法慢搜索由总预算收口（部分返回语义）。
- 协议 v9：响应是带部分性声明的对象，缺字段按 `DEVICE_PROTOCOL_VIOLATION` 拒绝，不静默当全量。
