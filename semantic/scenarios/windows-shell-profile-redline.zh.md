---
id: windows-shell-profile-redline
title: Windows 上复制到 PowerShell 启动文件由配置决定，规则的通配对大小写精确
proves: [PM-21, PM-24, DV-08]
---

# Windows 上复制到 PowerShell 启动文件由配置决定，规则的通配对大小写精确

[English](windows-shell-profile-redline.md) | 中文

<a id="given"></a>

## 给定

代理要把一个测试文件复制到模拟 Windows 设备上的 PowerShell 启动文件。写入范围是整块磁盘；路径只参与判定，不访问真实文件。引擎没有自己的敏感路径名单，所以启动文件只是一个普通文件：它会怎样由配置说了算。

<a id="when"></a>

## 当

1. 一条规则允许复制。对启动文件路径的原大小写、全小写、全大写以及两种目录分隔符分别判定，并分别以人在场且 `proceed`、无人值守且 `proceed`、AI 审核处置。
2. 再加一条规则，按写法原样拒绝这个启动文件路径。在人在场且 `proceed` 下对同样的路径重新判定。

<a id="then"></a>

## 那么

- 有允许复制的规则时，每种大小写和分隔符的变体在每种处置下都放行。引擎不自己对其中任何一个发问。
- 有拒绝规则时，与规则写法完全相同的路径被拒绝。规则的通配按字母原样比较，所以同一个名字的其他写法不会被它匹配：想把每种写法都禁掉的配置，要把每种写法都写出来。

<a id="glossary"></a>

## 术语表

- PowerShell 启动文件：PowerShell 启动时读取的用户脚本文件。
