---
id: linux-glibc-floor
title: 暂存拒绝需要高于下限 glibc 的 Linux 可执行文件
proves: [RT-11]
edge: [服务接口：Linux 可执行文件要求的 glibc 高于 2.28]
---

[English](linux-glibc-floor.md) | 中文

## Given

产品安装脚本承诺 Linux 宿主具有 glibc 2.28 或更新版本，暂存脚本执行的下限是 2.28。暂存脚本是每条打包路径都经过的那一个：`npm run pack:engine`、`npm run pack:device` 和双产物默认路径。

## When

1. 提供一对 `anywhere-engine` 和 `anywhere-device`，其最高 `GLIBC_` 符号版本需求不高于 2.28，带 `--target x86_64-unknown-linux-gnu`。
2. 再次提供同样两个，但设备的最高 `GLIBC_` 需求是 2.34。
3. 以 `--engine-only` 单独提供引擎，其最高需求是 2.30。
4. 以 `--device-only` 单独提供一个设备，它完全不含 `GLIBC_` 符号版本。
5. 不带 `--target` 提供一对 Mach-O，设备的字节里在 Linux 读取器会查看的位置写着 `GLIBC_2.34`。

## Then

1. 两个都被暂存；清单记录两个摘要，不记录任何 glibc 相关内容，因为下限是一次拒绝而不是包陈述的事实。
2. 暂存目录没有写入任何东西，拒绝指名 `anywhere-device` 和 `GLIBC_2.34`。
3. 没有写入，拒绝指名 `anywhere-engine` 和 `GLIBC_2.30`。
4. 设备被暂存：它不是 glibc 消费者，下限对它不适用。
5. 这一对按 darwin 暂存：glibc 下限只对 Linux 可执行文件读取，非 Linux 的可执行文件无论字节里有什么都不受约束。
