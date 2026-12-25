---
id: compaction-reserve-budget
title: 预判读 usage 基线触发，切点按尾部预算保留
proves: [CP-02, CP-03, CF-10]
edge: [地基：预判的 usage 基线有效但字符估算远低于阈值（长中文会话）, 地基：尾部预算内放不下两条消息]
---

[English](compaction-reserve-budget.md) | 中文

<a id="given"></a>

## 前提

长中文会话，模型已经成功回答过多轮：代理状态视图里有有效的 `context_used`（最后一次成功模型调用的 usage 基线加之后新增消息的估算）。配置 `window=128000`、`trigger_ratio=0.8`、`reserve_ratio=0.1`，尾部预算 12800 token。

<a id="when"></a>

## 经过

1. 用户继续对话，产品圆环显示上下文已 800K。此时字符估算（正文÷4，不含工具定义与协议包装）只有三十万上下，低于阈值；而 `context_used` 已远超 `window × trigger_ratio`。
2. 下一步开始前的 `pre_step` 做预判判定：读 `view_agent.context_used`，与阈值比较。
3. 预判触发压缩，切点从最新活条目往回累计到尾部预算为止。
4. 压缩完成后继续执行；圆环数字回落，与压缩后上下文（摘要 + 尾部原文）一致。
5. 另一条会话压缩完成后 `context_used` 被置空（基线无效窗口），退回字符估算判定，不空转也不漏判。

<a id="then"></a>

## 应该看到

- 预判在字符估算低于阈值、usage 基线超阈值时照样触发：判定的量是 `context_used`，不是字符估算。
- 切点落在尾部预算内：保留段（切点之后）的估算 token 不超过 `window × reserve_ratio`（放不下两条时保最尾部一条）。
- 切点不落在工具结果条目上（不得拆开调用与结果，CP-03 原有性质）。
- 基线无效时预判退回字符估算，行为与旧路径一致。
- 压缩后 `context_used` 置空，下一次成功模型调用重新建立基线（V-19 原有性质）。

<a id="glossary"></a>

## 术语表

- **尾部预算**：压缩后保留原文的 token 预算，`window × reserve_ratio`；切点按它从最新条目往回收敛。
- **usage 基线**：代理状态视图 `context_used` 里的数字：最后一次成功模型调用的 usage（prompt+completion），加之后新增消息的估算增量；与产品圆环同源（V-19）。
