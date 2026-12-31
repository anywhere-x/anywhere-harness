---
id: engine-runtime-platform-fallback
title: SDK 运行时从已安装的平台包启动引擎
proves: [RT-02, RT-03]
edge: [服务接口：宿主未指定引擎可执行文件，且已安装当前平台的引擎平台包, 服务接口：宿主显式指定引擎可执行文件，且已安装当前平台的引擎平台包, 服务接口：平台包清单的平台或架构与当前不一致, 服务接口：宿主指定的引擎可执行文件路径为空或仅含空白]
---

[English](engine-runtime-platform-fallback.md) | 中文

<a id="given"></a>

## 前提

宿主安装了 `@anywhere-x/engine-runtime`、入口包 `@anywhere-x/engine`，以及当前平台的平台包 `@anywhere-x/engine-<os>-<cpu>`。平台包只携带引擎可执行文件，以及写明其平台、架构和引擎可执行文件摘要的清单。设备执行器不在其中：它来自设备平台包 `@anywhere-x/device-<os>-<cpu>`，宿主已把它的路径以 `server.local_runtime.device_executable` 写进部署配置。

<a id="when"></a>

## 经过

1. 宿主调用 `startEngine()`，不给 `executablePath`，随后读取就绪地址并停止。
2. 宿主把另一个可执行文件作为 `startEngine()` 的 `executablePath` 参数传入，再次调用。
3. 在平台包的一份隔离副本中，宿主把清单改写为另一个平台，再次不带 `executablePath` 调用 `startEngine()`。
4. 宿主把为空或仅含空白的值作为 `executablePath` 参数传入，调用 `startEngine()`；再把 `null` 作为 `executablePath` 传入调用一次。

<a id="then"></a>

## 应该看到

- 启动的程序恰好是当前平台平台包中的可执行文件，按 `process.platform` 和 `process.arch` 解析得到，连接地址来自它的实际就绪行。启动器没有尝试其他平台的平台包。设备执行器不在该包里，启动器也不解析它：宿主取自设备平台包 `@anywhere-x/device-<os>-<cpu>`、写进 `server.local_runtime.device_executable` 的路径，原样出现在生成的引擎配置中。
- 宿主指定优先：第二次调用启动的是 `executablePath` 指定的可执行文件，而不是平台包里的。
- 第三次调用不启动与当前平台不符的可执行文件：启动被拒绝，启动器不改试其他来源，被拒绝的启动不创建数据根和子进程。
- 第四次调用在创建数据根和子进程之前被拒绝：错误指名两个来源，不以平台包的引擎顶替启动，事后不存在任何数据根。显式给成 `null` 的指定则按省略处理：只启动平台包里的引擎，就绪地址来自它，数据根就是宿主给的那个。
