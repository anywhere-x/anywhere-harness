---
id: experimental-workspace-tools-unavailable
title: 实验性工作空间工具不进入代理清单，产品仍可选择位置
proves: [TL-05]
edge: [工具与权限：显式选择和权限规则包含实验性内置工具]
---

[English](experimental-workspace-tools-unavailable.md) | 中文

<a id="given"></a>

## 前提

产品配置两个工作空间，同名文件在两处有不同内容。当前活跃空间是 A。代理的 `tools` 白名单显式包含 `Read`、`ChangeDirectory` 和 `SwitchWorkspace`，权限规则为两个实验性工具分别声明 `ask`。

<a id="when"></a>

## 经过

1. 观察实际发给模型的工具清单。模型仍生成 `ChangeDirectory` 与 `SwitchWorkspace` 调用。检查两次调用的结局、审批、派发和当前工作空间。
2. 模型调用 `Read` 读取相对路径。随后产品提交配置将活跃空间改为 B，配置生效后模型再次读取同一相对路径。

<a id="then"></a>

## 应该看到

- 模型清单包含 `Read`，不包含 `ChangeDirectory` 或 `SwitchWorkspace`。显式白名单和 `ask` 规则不使它们可用。
- 两次实验性工具调用都在审批和派发前被拒绝，无审批事项和派发记录。活跃空间和当前工作目录仍为原值，首次读取返回 A 的内容。
- 产品配置照常生效，代理在 B 中读取，返回 B 的内容。
