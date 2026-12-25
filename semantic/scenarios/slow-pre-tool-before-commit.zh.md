---
id: slow-pre-tool-before-commit
title: 模型回答后调用前钩子尚未返回
proves: [C-05, T-11]
edge: [地基：模型回答后、调用前钩子尚未返回]
---

# 模型回答后调用前钩子尚未返回

[English](slow-pre-tool-before-commit.md) | 中文

<a id="given"></a>

## 前提

主代理这一步的模型已经给出完整回答，并声明一个有外部副作用的工具调用。调用前钩子会在返回前停留一段时间。回答与 `step.started` 还在待随行缓冲里。

<a id="when"></a>

## 经过

1. 调用前钩子尚未返回。观察流水、正式时间线卡片和实时预览。
2. 钩子返回并放行。引擎提交派发，然后才把工具交给执行方。
3. 另一次执行里，同样在回答之后调用钩子，钩子返回拒绝。

<a id="then"></a>

## 应该看到

- 钩子返回前：流水里没有这一步的 `step.started` 与 `model.call`；正式时间线卡片还没有；实时预览展示这次回答。
- 放行之后：`step.started`、`model.call` 与 `tool.dispatched` 同一次提交，然后执行方才收到这次调用。
- 拒绝之后：完成态 `model.call` 保留工具调用，与对应的 `tool.ended(denied)` 同一提交落库，不写 `tool.dispatched`。

<a id="glossary"></a>

## 术语表

- **调用前钩子**：派发前同步调用的产品端点；可以拒绝或改写参数。
- **实时预览**：落库前的临时展示。
