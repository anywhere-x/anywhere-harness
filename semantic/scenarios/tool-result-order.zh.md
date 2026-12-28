---
id: tool-result-order
title: 发给模型的工具结果按声明顺序排列，与完成顺序无关
proves: [M-04, K-16]
edge: []
---

# 发给模型的工具结果按声明顺序排列，与完成顺序无关

[English](tool-result-order.md) | 中文

<a id="given"></a>

## 前提

会话 `s-92`，主代理 `m`。第 1 步模型交出三个工具调用，声明顺序为
`[A（并发安全）, B（有副作用）, C（并发安全）]`。A、C 各耗时 1 秒，B 耗时 3 秒。

<a id="when"></a>

## 经过

1. 内核按工具声明分组执行：B（有副作用）按声明顺序先单独执行；A、C 并发派发。
2. 完成顺序是 A → C → B（B 最慢）。
3. 这一步做完，下一次问模型：模型插口把上下文交给供应商适配器之前，把这条
   助手消息后面那段工具消息按声明顺序重排为 A、B、C。
4. 供应商适配器（任一协议）收到的工具结果顺序都是 A、B、C。

<a id="then"></a>

## 应该看到

- 供应商请求体里工具结果与其在助手消息 `tool_calls` 里的顺序一致（A、B、C），
  与完成顺序（A、C、B）无关；
- 三个适配器（openai-chat、anthropic、responses）没有各自的重排逻辑——排序
  只发生在模型插口公共层一处。

<a id="glossary"></a>

## 术语表

- **声明顺序**：助手消息里 `tool_calls` 数组的顺序——模型表达这些调用的先后。
- **公共层**：模型插口里供应商适配器之外的那一层（`packages/engine/crates/engine-runtime/src/model_http/request.rs` 的 `reorder_tool_results`，按 `engine-core/src/lib.rs` 的 `order_tool_results` 排序），
  M-04 指定的唯一重排点。
