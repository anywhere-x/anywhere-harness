# @anywhere-x/engine

[English](README.md) | 中文

从 npm 平台包解析当前平台的 anywhere 引擎可执行文件，以及它旁边的 anywhere-device 执行器。两者都不在这个包里：每个平台包 `@anywhere-x/engine-<os>-<cpu>` 携带一个 `anywhere-engine` 可执行文件、引擎从自己所在目录启动的 `anywhere-device` 执行器，和一份清单，清单写明平台、架构和两个可执行文件各自的 SHA-256；本入口包把全部六个平台包列为可选依赖。npm 只安装与机器操作系统和 CPU 匹配的那一个；所在平台还没有发布平台包的机器，仍然能安装本包。要求 Node 22.16 或更新版本。

<a id="resolve-the-executable"></a>

## 解析可执行文件

`engineExecutable()` 返回它所在平台的引擎可执行文件的绝对路径：

```js
import { engineExecutable } from "@anywhere-x/engine";

const executable = await engineExecutable();
```

结果只读自唯一一个包，包名由 `process.platform` 和 `process.arch` 得出。不在 `PATH` 或文件系统的其他任何位置查找，不尝试其他平台的平台包，不支持的平台上会按名称拒绝。

交回路径之前，平台包的清单必须声明当前的平台和架构，并指明这个平台使用的可执行文件。否则不交出该路径。

`engineExecutable()` 不打开可执行文件。文件不存在或无法运行时，由操作系统在启动器启动它时报告，与宿主自己指定的可执行文件完全一样。若还要证明文件没有被改动，对该路径调用 `verifyEngineExecutable()`：它读取可执行文件，并与清单里的 SHA-256 比对：

```js
import { engineExecutable, verifyEngineExecutable } from "@anywhere-x/engine";

const executable = await engineExecutable();
await verifyEngineExecutable(executable);
```

校验是可选的：`@anywhere-x/engine-runtime` 不调用它，因为每次启动都读完整个引擎是启动过程中最慢的一步。文件读不到时，报告的是操作系统自己的错误，不做包装。

<a id="resolve-the-device-beside-the-engine"></a>

## 解析引擎旁边的设备

引擎从自己所在的目录启动本机设备，所以平台包在引擎旁边携带设备执行器。自己启动设备的宿主从同一个包里取它，这样两者就是该包发布的那一对：

```js
import { deviceExecutable, verifyDeviceExecutable } from "@anywhere-x/engine";

const device = await deviceExecutable();
await verifyDeviceExecutable(device);
```

`deviceExecutable()` 的解析方式与 `engineExecutable()` 完全相同，取自同一个包，只多一种结果：在引擎与设备开始一起发布之前发布的包不携带设备，报告为 `ERR_ENGINE_PLATFORM_PACKAGE_NO_DEVICE`。这样的包仍然是有效的引擎包。

<a id="which-errors-are-raised"></a>

## 会抛出哪些错误

- `ERR_ENGINE_PLATFORM_PACKAGE_MISSING`：当前平台的平台包未安装。错误信息写明缺失的包名。
- `ERR_ENGINE_PLATFORM_PACKAGE_INVALID`：平台包已安装，但它的清单没有描述当前平台。由 `verifyEngineExecutable()` 或 `verifyDeviceExecutable()` 抛出时，还表示可执行文件与清单里的摘要不一致，或给出的路径不是平台包指明的那个。
- `ERR_ENGINE_PLATFORM_PACKAGE_NO_DEVICE`：只由 `deviceExecutable()` 抛出。该包发布于引擎与设备开始一起发布之前，不携带设备。

三者都在启动任何进程之前抛出。宿主自己没有指定引擎可执行文件时，由 `@anywhere-x/engine-runtime` 捕获前两个错误。

<a id="terms"></a>

## 术语表

- **平台包**：`@anywhere-x/engine-<os>-<cpu>`，携带一个平台的引擎可执行文件及其旁边的设备执行器、它们的清单和包清单的 npm 包。
- **入口包**：本包。它不携带可执行文件，只列出各平台包。
