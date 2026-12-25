---
id: copy-file-transfer-bounds
title: CopyFile 核对有界完整的来源文件后原子发布目标
proves: [DV-36]
edge: [执行设备环境：有界复制普通文件与空文件, 执行设备环境：有界读取未到末尾、长度或摘要不符, 执行设备环境：来源设备不支持 stat 摘要, 执行设备环境：来源文件超过 16 MiB]
---

[English](copy-file-transfer-bounds.md) | 中文

<a id="given"></a>

## 前提

代理在两个工作空间之间调用 CopyFile。来源设备提供带 SHA-256 的 `stat` 和声明总长度及 EOF 的范围 `read`。目标设备支持一次完整的原子 `write`。

<a id="when"></a>

## 经过

1. 分别复制一个小文件和一个空文件。
2. 复制大于 16 MiB 的文件，再对不声明 `file.stat` 摘要的设备请求复制。
3. 让来源在读取中给出提前 EOF、未读到 EOF、与声明不同的总长度或字节，或在读取之后交回不同摘要。

<a id="then"></a>

## 应该看到

- 小文件通过真实路径、长度、EOF 和 SHA-256 核对后，只向目标发送一次完整的原子写入。空文件也须核对零长度、EOF 和空内容摘要（DV-36）。
- 超过 16 MiB 时返回 `RESOURCE_EXHAUSTED`，缺少摘要能力时返回 `DEVICE_UNSUPPORTED`。这两种情况下均未读取正文或写入目标（DV-36）。
- 任何长度、EOF 或摘要证据不完整均导致复制失败，目标保留原内容（DV-36）。
