---
id: engine-internal-wait-same-commit
title: BL-12 挂起与派发、租约删除同一次提交
proves: [BL-12, C-03, L-05, R-03]
edge: [运行设施：引擎内立即等待且为本步唯一未结调用]
---

# BL-12 挂起与派发、租约删除同一次提交

[English](engine-internal-wait-same-commit.md) | 中文

<a id="given"></a>

## 前提

主代理这一步只有一次调用，走 BL-12 的挂起路径：有可等来源，所以会写 `wait.started` 并挂起，不是 BL-22 的跳过。它是这一步唯一未结调用。`step.started` 与 `model.call` 还在待随行缓冲里。推进者持有当前租约凭证。

<a id="when"></a>

## 经过

1. 裁决放行。
2. 引擎把派发、等待开始和放开租约放进同一次提交。
3. 提交完成。

<a id="then"></a>

## 应该看到

- `step.started`、`model.call`、`tool.dispatched` 与 `wait.started` 在同一事务里，租约删除也在这一事务里。
- 提交后代理挂起，原凭证不再持有租约。
- 不存在「派发已提交、等待尚未开始」或「等待已开始、原凭证仍持有租约」的窗口。

<a id="glossary"></a>

## 术语表

- **BL-12 挂起路径**：有可等来源时写出 `wait.started` 并释放执行权。
- **BL-22 跳过路径**：没有可等来源时不写 `wait.started`，直接交回跳过结果。
