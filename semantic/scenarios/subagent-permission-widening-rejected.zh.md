---
id: subagent-permission-widening-rejected
title: 子代理权限比主代理宽时按具体字段拒绝，不创建子代理
proves: [CF-11, PM-25, PM-28]
edge: [地基：子代理定义的 `permission` 展开并合并显式片段后仍比主代理宽（如写轴更大）]
---

# 子代理权限比主代理宽时按具体字段拒绝，不创建子代理

[English](subagent-permission-widening-rejected.md) | 中文

<a id="given"></a>

## 前提

用一个真实引擎进程加脚本化模型服务复现。主代理选用预设 `workspace_default`，写范围是
`{workspace}` 与 `{tmp}`。产品在请求配置里声明了子代理定义，模型调用 `DispatchSubagent` 派遣它们。
比较用占位符原文，不先展开成真实目录。

<a id="when"></a>

## 经过

1. 模型派遣一个子代理定义，它的写范围写成 `{workspace}-old`，并带合法的权限预设引用、权限显示名和说明。
2. 模型派遣另一个子代理定义，它的写范围写成 `{workspace}/src`，同样带权限预设引用和权限显示名。

<a id="then"></a>

## 应该看到

- 第一步被拒绝：这次派遣调用的结果是失败，指出扩权字段 `permission.paths.write.allow`，不是把拒绝说成
  权限预设引用非法（PM-25）。这次调用没有派发，流水里没有创建子代理，也不存在这个子代理（CF-11）。
- 第二步被接受：`{workspace}/src` 落在主代理 `{workspace}` 的目录底下，算收紧。创建出的子代理读到的权限里
  保留声明的权限预设引用和权限显示名，写范围就是声明的 `{workspace}/src`，在不在与态度沿用主代理的取值
  （PM-25、PM-28、CF-11）。

<a id="glossary"></a>

## 术语表

- **父权限上限**：派遣时主代理有效权限施加的限制，子候选不能放宽。
- **收紧**：子代理的每一条路径与主代理某条相同，或落在主代理某条的目录底下。
- **权限预设引用**：`permission.preset`，查找引擎已声明预设并完整展开的引用，保留用于回显。
- **权限显示名**：`permission.name`，产品模式标记，原样透传与回显，不参与权限计算。
