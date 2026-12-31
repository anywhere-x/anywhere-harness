---
id: release-built-once
title: 一次发布只装配一次成一个包目录，每次发布都先校验它再发布
proves: [RT-12]
edge: [服务接口：十九个包中有缺失或 tarball 携带的版本不止一个或混有不属于这十九个的包]
---

[English](release-built-once.md) | 中文

<a id="given"></a>

## 前提

三个构建作业已上传十二个平台包 tarball，七个库包 tarball 打在旁边，工作流把它们平铺在一个目录里。registry 上放着上一次发布。一次中途停止的发布（如 v0.3.1，停在 npm 拒绝创建的四个包名中的第一个）过去意味着全部重新构建：唯一的 tarball 就是那次运行自己的构建产物，重跑一次就重新构建一次。

<a id="when"></a>

## 经过

1. 要求 `release-bundle` 把该目录装配成 `release-<version>/`，并给一个 registry 做发布计划。
2. 再次要求它运行，不给 registry。
3. 再次要求它运行，而 registry 拒绝了计划；缺十九个中的一个；多一个不属于十九个的 tarball；其中一个版本不同；其中一个的文件名与它装的包不符；一个不是 tarball 的文件；一个不带 `package.json` 的 tarball。
4. 要求 `verify` 读取一个照原样写出的包目录；再读取一个 tarball 被同名的另一个替换的、一个缺 tarball 的、一个 `checksums.sha512` 被改动的、一个清单被截短的、一个没有清单的。
5. npm 自己打一个文件路径超过 ustar 100 字节的包，包目录读取这个 tarball。
6. 以程序方式运行，对同一个输出目录要求 `assemble` 两次。
7. 以程序方式运行发布器，用 npm 本身，对着测试自己的 registry：先是两个 registry 没有的 tarball，然后同样两个再来一次；然后是三个、registry 拒绝第二个，再是同样三个而拒绝已解除；然后对 registry 持有的一个和没有的一个运行 `--plan`。
8. 对着测试自己的、已经把上一个版本作为 `latest` 持有的 registry，先以 `--tag candidate` 运行发布器，然后在 npm 从该 registry 按精确版本和不带版本各安装过一次之后，以 `--promote latest` 运行，再以 `--promote latest` 运行一次。
9. 按发布分支、运行编号和源码树相同的合并提交分别请求同一份构建。再换用不同源码树、错误 tag 或运行、PR 构建、失败的构建，以及来源字段缺失或改变的包目录。

<a id="then"></a>

## 应该看到

1. `release-<version>/` 放着十九个 tarball、`manifest.json`、`checksums.sha512` 和 `verification-report.json`。清单按发布的顺序列出十九个包，每个带名称、版本、shasum（registry 回读的摘要）、sha512、大小和文件数；报告带着校验结果、计划的状态和输出。
2. 报告带着校验结果而没有计划；没有向任何 registry 询问。
3. 这些情况下一个文件都不写入，拒绝指名缺的包、多的 tarball、两个版本、该文件，或 registry 自己的话。
4. 第一个被接受并交回它的清单，发布器据此读取 tarball；其余五个各自被拒绝并指名坏在哪里。
5. 名称、版本、文件数和 shasum 与 npm 说的一致。
6. 第二次被拒绝：一个包目录只写一次。
7. npm 发布每个 tarball，发布器回读每个摘要，registry 持有的是 tarball 自己的 shasum；第二次运行发现每个包都已带着这些字节在那里，什么也不写。中途停止的那次留下第一个已发布、第三个从未尝试，下一次运行不用 `--replace` 就从停下的地方继续发布；计划指名哪些在、哪些不在，什么也不发布。
8. 这个版本只落在 `candidate` 下，`latest` 仍指向上一个版本；按精确版本安装得到的就是 npm 打的那个包，不带版本的安装仍安装上一个版本。提升把 `latest` 移到它并回读，什么也不发布，同样不带版本的安装现在安装到这个版本。一次提升若要指向 registry 并未以这些字节持有的版本，就在第一次移动之前停止；一次移动失败或回读不符，就停在那个包并指名它；`--promote` 旁边拒绝 `--replace`。
9. 通过的请求都从匹配的发布分支推送中取得同样的十九个文件，其余情况在发布前停止。发布 PR 还核对分支头提交和预合并的源码树。

<a id="glossary"></a>

## 术语表

- **包目录**：`release-<version>/`，十九个 tarball 连同清单、校验和与验证报告，作为一个制品上传；发布——该运行自己的，或之后一次独立的——先下载并校验它，再把任何东西交给 npm。
- **计划**：`publish-packages.mjs --plan`，询问 registry 持有什么、npm 会不会发布每个 tarball，不改动任何东西。
- **候选版**：以 `--tag candidate` 发布的版本：在 registry 上，可按精确版本安装，在 `--promote latest` 把 dist-tag 移到它之前对 `npm install <name>` 不可见。
