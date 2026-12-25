# `@anywhere-x/sdk-runtime`

用宿主提供的可执行文件启动和停止 anywhere 引擎子进程。本包不分发引擎。`startEngine()`
从子进程的 stdout 就绪行 `Engine started: http://…` 读取实际监听地址，宿主随后通过
`@anywhere-x/sdk` 访问引擎的 HTTP 接口。

## 启动和停止

```ts
import { startEngine } from "@anywhere-x/sdk-runtime";

const engine = await startEngine({
  executablePath: "/opt/anywhere/bin/anywhere",
  env: { ANYWHERE_ALLOW_PRODUCT_REGISTRATION: "true" },
});
console.log(engine.baseUrl);
await engine.stop();
```

也可以在启动 Node 宿主前设置环境变量 `ANYWHERE_ENGINE_BIN`，省略 `executablePath`。
显式参数优先，两者均未提供时直接报错。相对路径按宿主调用时的工作目录解析，不查找 `PATH`。
停止是幂等的，先请求子进程优雅退出，超时才强制终止。

启动超时或引擎就绪前退出时，`startEngine()` 以 `EngineStartupError` 拒绝，`message`
报告超时、退出码或信号。就绪前退出时，`diagnostic` 可携带引擎发出的 SQLite schema
版本不匹配诊断，供人可读日志使用。启动流程仍按 stdout 就绪行和真实进程状态判断，
原始 stderr 不进入错误。无法启动可执行文件时，仍保留操作系统返回的结构化错误。

## 数据与配置

可用 `dataDir` 指定引擎的数据根和工作目录。调用方目录在停止后保留，省略时创建自动清理的临时目录。
可选 `config` 是部署配置对象，例如：

```ts
const engine = await startEngine({
  dataDir: "/data/my-engine",
  config: {
    server: { deployment_mode: "single", host: "127.0.0.1", local_devices: "allow" },
    components: {
      store: { type: "sqlite", config: { path: "engine.db" } },
      message_bus: { type: "in_process", config: {} },
    },
    auth: { allow_product_registration: true },
  },
});
```

配置写入数据根下的 `engine-config.json`，在写入内容前限制访问权限。显式 `host` 和 `port`
覆盖配置对象中的对应值，`port: 0` 由引擎选择空闲端口。SDK 使用就绪行返回的地址。

归档内容由引擎巡检自动清理，默认保留 7 天（604800 秒）。宿主可在 `config.server.archive_retention_s`
覆盖为正有限秒数。`config.server.allow_archive_delete` 默认关闭，开启后已认证产品可用
`client.deleteSession({ session_id, request_id })` 永久删除自己的已归档会话。
删除后保留会话编号的清除记号与产品权属。该会话上的后续写请求返回 `SESSION_NOT_FOUND`。

## 构建和验证

从仓库根目录运行 `npm run build --workspace @anywhere-x/sdk-runtime` 编译启动器。
`npm test --workspace @anywhere-x/sdk-runtime` 用 Node 子进程测试进程管理和配置传递，无需引擎二进制。

## 术语表

| 术语 | 定义 |
|---|---|
| 运行时入口 | `startEngine` 和 `stopEngine`，用于管理外部引擎进程。 |
| 就绪行 | 引擎启动完成后打印到 stdout 的一行，含实际监听地址。 |
| 数据根 | 引擎子进程的工作目录，也是相对数据路径和临时配置的落点。 |
