---
id: mailbox-optional-label-no-source
title: 收件箱等待不依赖展示说明，没有消息来源则直接跳过
proves: [A-07, BL-12, BL-22, TL-15]
edge: [地基：没有在途投递、没有执行中的子代理、也没有后台进程行, 工具与权限：没有在途投递、没有执行中的子代理、也没有后台进程行, 工具与权限：WaitMailbox 调用不带 wait_for]
---

[English](mailbox-optional-label-no-source.md) | 中文

<a id="given"></a>

## 前提

一个代理没有在途投递、运行中的子代理或后台进程；另一个代理仍有可等待的子代理。

<a id="when"></a>

## 经过

1. 两个代理都不填写 wait_for，只带合法截止时长调用收件箱等待。

<a id="then"></a>

## 应该看到

- 没有来源的代理直接得到 skipped 和明确原因，不写等待开始、不挂起。
- 有来源的代理正常开始等待；派发参数保持未填写展示说明的原样，说明不是执行条件。

<a id="glossary"></a>

## 术语表

- **展示说明**：wait_for 中给人看的短文本，不参与等待判断。
