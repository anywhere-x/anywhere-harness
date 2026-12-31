# @anywhere-x/device

[English](README.md) | 中文

不依赖桌面应用运行 Rust 设备，或从 Node 创建设备宿主。CLI 与 SDK 一同发布。安装、导入、帮助和状态都不会启动设备。要求 Node 22.16 或更新版本。请安装与当前操作系统/架构匹配的可选原生包；不要使用 `--omit=optional`。

```sh
npm install -g @anywhere-x/device
anywhere-device config                     # interactive; only when explicitly requested
anywhere-device config --show
anywhere-device start
anywhere-device status
anywhere-device restart
anywhere-device stop
```

<a id="configure-one-transport"></a>

## 配置一种传输

```sh
anywhere-device config --type ws --engine-url https://engine.example.com
anywhere-device config --type https --host 0.0.0.0 --port 8443 --cert /etc/device/server.pem --key /etc/device/key.pem
anywhere-device config --type http --host 127.0.0.1 --port 8080
```

选择其中一行，然后运行 `start`。修改正在运行的配置文件后，运行 `restart`。不带 TLS 的 HTTP 只限回环地址。HTTPS 需要服务器证书链和一个属主私有的密钥。在 Windows 上这是访问列表的事实，对应 POSIX 上的 `chmod 600`：证书不得被其他账户写入，密钥只允许本账户、`SYSTEM` 和管理员组读取，其他账户一律不得读取（`icacls <文件> /inheritance:r /grant:r <账户>:(F)`）。通配监听地址不是客户端可用的地址：请把证书所覆盖的服务器名交给客户端。远程引擎请使用 HTTPS/WSS。引擎地址可以带部署前缀。所选引擎必须接受反向连接，并已配置主密钥环。独立连接不需要产品 JWT。经引擎调用的客户端仍然需要有效的引擎访问权限和设备操作令牌。

<a id="explicit-plaintext-ws-on-a-trusted-network"></a>

### 在可信网络上显式使用明文 WS

`config` 接受远程引擎的 `http://` 或 `ws://` 地址。CLI 会警告凭据和文件内容可能在传输中被拦截或篡改。输入 `y` 或 `yes` 保存该连接。按回车或回答 `n` 保留先前配置。`restart` 沿用已保存的选择；配置另一个地址需要重新选择。这不会启用远程 HTTP 监听，也不会把 HTTPS/WSS 降级。

没有终端时，除非命令显式同意，否则远程明文 WS 会被拒绝：

```sh
anywhere-device config --type ws --engine-url http://engine.example.com:8788 --allow-insecure-ws
```

在 Node 的 `startDevice` 里，只对选定的明文 WS 连接设置 `allowInsecureWebSocket: true`。安全地址或回环地址不需要这项例外。

`start` 在后台运行宿主。`stop` 通过私有控制套接字寻址，从不使用保存的进程号。在**每个**命令上添加 `--identity-dir /absolute/private/directory` 可以选择另一个配置文件目录。默认位置在 macOS 上是 `~/Library/Application Support/AnywhereDevice`，在 Windows 上是 `~/AppData/Local/AnywhereDevice`，在 Linux 上是 `~/.local/state/anywhere-device`。请使用专门的目录（POSIX 上权限 0700），位于工作区和共享文件夹之外。宿主使用私有文件，不提示交互式钥匙串解锁。不需要管理员权限。在 Unix 上，`control.sock` 的完整路径必须不超过 103 字节；必要时请选择较短的 `--identity-dir`。

<a id="give-a-client-access"></a>

## 授权客户端访问

```sh
anywhere-device token --out /absolute/private/new-token-file
```

使用私有的目标目录（在 Windows 上，文件必须继承私有 ACL）。这次显式导出会创建一个新的私有文件；它不替换已有文件。不要把令牌粘贴到日志、命令行参数或仓库里。只传递这个操作令牌和 `endpoint`（WS）或服务地址（HTTPS）。不要共享身份目录。**同一个操作令牌授权在所选设备上访问文件、执行 shell 命令、运行后台进程和使用 MCP。** 这包括先前签发的令牌；不需要新的令牌、endpoint 或额外的启动设置。任何能访问这个凭据并连得上服务的人，都能以设备的系统账户操作设备。升级前请检查谁持有已有令牌。请使用专门的、最小权限的账户和加密传输。按请求的沙箱要求和资源属主检查仍然适用。交互式终端需要单独的 PTY 支持。

## Node

```js
import { startDevice } from '@anywhere-x/device';
const device = await startDevice({ type: 'ws', engineUrl: 'https://engine.example.com' });
try {
  const { endpoint } = device.status();
  await deliverToTrustedClient(endpoint, device.operationToken());
  await waitForShutdown();
} finally {
  await device.stop();
}
```

`startDevice` 也接受 `{ type: 'https', host, port, tls: { certFile, keyFile } }` 和回环的 `{ type: 'http', host, port }`。`identityDir` 选择一个私有配置文件目录，`executablePath` 选择一个可信的二进制文件；没有指名它们的环境变量。独立 CLI 用 `--device-binary` 接受同一个路径。`createHostedDevice` 是更底层的入口，面向已有产品宿主，需要显式的操作范围、产品认证和 endpoint 持久化回调。独立 CLI 不使用这些回调。

<a id="resolve-the-device-executable"></a>

## 解析设备可执行文件

`deviceExecutable()` 返回与所在操作系统和 CPU 匹配的平台包 `@anywhere-x/device-<os>-<cpu>` 中设备执行器的绝对路径。引擎平台包只携带引擎；设备执行器经本包取得：

```js
import { deviceExecutable, verifyDeviceExecutable } from '@anywhere-x/device';

const device = await deviceExecutable();
await verifyDeviceExecutable(device);
```

结果只读自唯一一个包，包名由 `process.platform` 和 `process.arch` 得出。不在 `PATH` 或文件系统的其他任何位置查找。平台包的清单必须声明该平台、指明这个平台使用的可执行文件，并写明本包所说的设备协议，因为协议不同的设备无法与引擎配对。`deviceExecutable()` 不打开可执行文件；`verifyDeviceExecutable()` 读取它，并与清单里的 SHA-256 比对，`startDevice` 从平台包启动设备之前会做这项校验。平台包未安装时，`deviceExecutable()` 抛出 `ERR_DEVICE_PLATFORM_PACKAGE_MISSING`；清单不可读、描述的是另一个平台、没有设备条目或写明的是另一个设备协议时，抛出 `ERR_DEVICE_PLATFORM_PACKAGE_INVALID`。内容与摘要不一致，或路径不是平台包指名的那个时，`verifyDeviceExecutable()` 抛出后者。操作系统读不到的文件，由操作系统自己的错误报告，不做包装。

本包在一个名字下装着两样东西：反向 WS 设备的 Node 代码（`startDevice`、`createHostedDevice`），以及"设备可执行文件在哪"的解析。两者在包内彼此分开，都从 `@anywhere-x/device` 导入。解析要不要单独成一个包是一个尚未裁决的问题，已登记为问题登记 Q-0078，其中记录了两种定法及各自的代价。

<a id="terms"></a>

## 术语表

- **Endpoint**：引擎签发的 WS 地址。仅有这个地址不授予任何访问权。
- **操作令牌**：客户端在设备请求上出示的凭据。
- **重连凭据**：限定于配置文件目录和目标引擎地址的私有证明。引擎只保存它的校验值。请跨重启保留该目录；丢失它就失去绑定。新的运行时无法复用旧的终端或进程句柄。
