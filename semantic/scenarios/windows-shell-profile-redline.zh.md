---
id: windows-shell-profile-redline
title: Windows 的 PowerShell 启动文件写入始终需要人工批准
proves: [PM-13, PM-21, PM-24, DV-08]
---

[English](windows-shell-profile-redline.md) | 中文

<a id="given"></a>

## 前提

代理准备把测试文件复制到模拟 Windows 设备上的 PowerShell 启动文件。权限规则允许复制，写入范围为全盘；所有路径只参与判定，不访问真实文件。

<a id="when"></a>

## 经过

1. 分别使用启动文件路径的原始大小写、全小写、全大写，以及两种目录分隔符判定写入。
2. 分别采用人工在场、无人值守和 AI 审查处置同一次判定。

<a id="then"></a>

## 应该看到

- 所有大小写与分隔符变体都命中同一敏感路径红线，允许规则不能消除红线。
- 人工在场时等待人工批准；无人值守或 AI 审查时直接拒绝，不执行复制。

<a id="glossary"></a>

## 术语表

- PowerShell 启动文件：PowerShell 启动时读取的用户脚本文件。
- 红线：敏感路径的写入必须由人批准。
