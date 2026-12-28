# Runtime distribution

English | [中文](runtime.zh.md)

This chapter belongs to the [service interface spec](./README.md). For how constraints are written and numbered, see the spec overview.

## Runtime distribution

`@anywhere-x/engine-sdk` wraps the HTTP interface. A product that only connects to a remote engine needs only that package.
`@anywhere-x/engine-runtime` provides `startEngine` and `stopEngine`, which start the local engine with a Rust executable delivered or deployed by the host. The runtime package depends on `@anywhere-x/engine-sdk`, and once ready hands the connection information to `AnywhereClient` to use.

- **RT-01** The runtime entry only does process management: spawn the engine child process, wait for readiness, hand back the connection information,
  stop. It does not embed the engine, make no in-process calls and cache no engine state — the same principle as the entry layer
  (translate only, decide nothing). Between engine and product there is still only the HTTP service interface (the remaining chapters of this spec),
  and runtime distribution creates no second call path.
- **RT-02** The host is responsible for delivering a Rust engine executable suited to the target operating system and architecture. The npm release of `@anywhere-x/engine-runtime` contains only the artifacts of the Node launcher, the documentation and the package manifest. Neither SDK package contains the engine. The engine executable is distributed only through the platform packages `@anywhere-x/engine-<os>-<cpu>`, and an engine platform package carries the engine executable alone. The device executor is distributed only through the device platform packages `@anywhere-x/device-<os>-<cpu>`. When the engine starts its local device, it runs the executable the host designates in the deployment configuration as `server.local_runtime.device_executable`. It MUST NOT infer where the device executor is from its own location: an engine that looks for the device executor beside itself cannot be delivered without it, and runs whatever has been put in that place. Whether the device and the engine speak one device protocol is decided by the versions the device reports once it has started (DV-26), never by where the file is; the host MUST deliver a device executor that pairs with the engine on one device protocol. The platform packages enter `@anywhere-x/engine-runtime` as `optionalDependencies` through the entry package `@anywhere-x/engine`; when no platform package is installed, the launcher itself can still be installed and used (a product that only connects to a remote engine needs no local engine binary). A host release MUST NOT contain development databases and their WAL/SHM, node locks, caches, runtime data, development-machine configuration or credentials. On the device side `@anywhere-x/device` is the entry package of the device platform packages and at the same time the standalone Node Device: the code that resolves the platform package's executor from its manifest belongs to that package and to no other (Q-0078). Engine-required assets are delivered per RT-09.
- **RT-03** Use the `executablePath` of `startEngine` to designate the engine executable. A relative path is resolved against the host working directory at call time. When the parameter is omitted, the executable is resolved from the platform package `@anywhere-x/engine-<os>-<cpu>` of the current platform, deterministically from `process.platform` and `process.arch` and through the entry package `@anywhere-x/engine`; its manifest's platform and architecture MUST match the current ones. These two sources are the only sources: the host's designation and the platform package, in this fixed order. The host designates a path through the parameter only: no environment variable names an engine executable, so one Node process cannot silently aim its engine at another executable through its environment. When neither yields a path, or the designated path is empty or whitespace only, startup MUST be rejected before creating the data root or the child process, naming both sources. It MUST NOT search `PATH`, MUST NOT look for an engine at conventional locations on the file system, and MUST NOT use a sibling source tree or build directory. It MUST NOT enumerate candidates or fall back to another platform. When the executable the platform package resolved to is missing, cannot be executed, or its manifest's platform or architecture differs from the current one, it is handled as a designated executable that does not exist or cannot be executed, and no other source is tried. The device executable the engine starts its local device with follows the same principle, through the deployment configuration (RT-08) alone: the host designates it only as `server.local_runtime.device_executable`, no environment variable names a device executable, and for the engine the host's designation is the only source — it MUST NOT resolve a device platform package by itself, so the engine never starts a device other than the one the host named. The path of the device executable is an installation fact of the machine rather than a way to run the process, so it is deployment configuration and not a `startEngine` parameter or a command-line option.
- **RT-04** When no `config` is provided, the launcher uses the engine's environment configuration entry and provides `ANYWHERE_DEPLOYMENT=single` to the child process as the default value. The host may explicitly override that value through `options.env`. `single` uses SQLite and the in-process bus and connects to no external database or Redis. When a complete `config` is provided, `server.deployment_mode` is kept and assembled by the engine. The PostgreSQL or MySQL and Redis required by `cluster` are provided by the deployer; the launcher installs none of these services and replaces no deployment mode.
- **RT-05** The connection information is handed back only when a complete ready line ending with a newline, starting with `Engine started: ` and carrying the actual HTTP listening address is received on the child process stdout. On timeout, or when the process exits at startup, startup is rejected, reporting the timeout or the actual exit code and signal, guessing no port and not retrying. The child process's raw stderr is not concatenated into the public error, to avoid leaking configuration and credentials. When the designated executable does not exist or cannot be executed, the startup Promise MUST keep the operating system's structured spawn error, which the host can catch. The failure path waits for the child process stdio to close and cleans up only the automatically created data root.
- **RT-06** Stopping first requests a graceful exit (the engine's existing semantics: close the HTTP service, wait for background advancing to wind down); POSIX uses SIGTERM, Windows uses an inherited stdin control pipe created by the SDK and held only by parent and child processes; a fixed shutdown frame or a parent-end EOF both enter the same stop boundary, adding no HTTP interface and reading no request environment command. Forced termination happens only when the exit is unconfirmed and the original stop budget is exceeded. Concurrent and repeated `stopEngine` calls share the same stop result, returning after the actual exit and not reporting completion early. When the child process has already exited or was terminated by a signal, it truthfully returns the exit mode and completes the temporary-directory cleanup of RT-07.
- **RT-07** `dataDir` designates the engine data root and the child process working directory. A relative path is resolved against the host working directory at call time; a missing directory is created before startup, and a caller-designated directory and data are kept after stop or failed startup. When omitted, a temporary directory is used, cleaned up after stop or failed startup. The SDK package directory and the npm cache MUST NOT be used as a runtime data location. Device-side files still land in each Device's own data root.
- **RT-08** `startEngine` may receive a deployment configuration object `config` isomorphic to YAML (`server`, `components`, `auth`). When an object is provided, it is used to generate `engine-config.json` inside the data root and handed to the Rust engine's `--config`, without filling in deployment configuration from environment variables. An explicit `host` or `port` parameter overrides the corresponding field in the object. When no port is designated, `0` lets the engine choose a free port. The configuration file MUST be a single-link regular file; a symbolic link, a hard link or a change of file identity MUST be rejected before truncation and writing. Both a new file and an overwritten old file MUST restrict access permissions before content is written. On POSIX only the current account can read and write. Windows goes by the actual owner and DACL; only the current account and the OS privileged accounts SYSTEM and Administrators can access. Secrets in the configuration MUST NOT enter logs.
- **RT-10** A local product calls `upgradeEngineDatabase` before starting the embedded engine; `db upgrade --sqlite <file>` of the same Rust executable acquires the deployment exclusive lock and verifies the version, backing up first and then upgrading in a transaction only when there are continuous increments. On failure it does not start; with no database it is left to normal startup initialisation. Ordinary `startEngine` does not implicitly upgrade, and a remote connection does not call this entry.
- **RT-09** The machine contracts and assets the engine needs to run are delivered by the host together with its Rust engine. The authoritative source of each is in the table below. Derivatives compiled into the program or delivered with it MUST be taken from that source, keeping the content or the generation relationship verifiable. Delivery MUST NOT fall back to loading from an old source tree or an SDK package directory, and MUST NOT copy arbitrary JSON, front-end directories or runtime data. When a registered required asset is missing, illegal, of the wrong file type or its path passes through a symbolic link, generation or validation MUST reject, and MUST NOT replace an existing valid release. The missing and illegal handling of the type registry is in foundation J-07.

### Delivered assets and authoritative sources

| Item | Sole authoritative source (relative to repository root) | Rust delivery binding |
|---|---|---|
| Engine prompts | `system.md`, `sub_agent.md`, `sub_agent_work.md` under `packages/engine/crates/engine-runtime/src/prompts/` | One general prompt and one role prompt each for main and sub agents are compiled into `engine-runtime` through `include_str!` and delivered with the Rust executable. |
| Subagent progress | `semantic/specs/03-tools/contracts/subagent-progress.json` | Compiled into the Rust Store from the authoritative file. |
| Device operations | `semantic/specs/04-device/contracts/device-operations.schema.json` | Rust uses the device-protocol copy generated from the authoritative contract. |
| Type registry | `semantic/specs/01-foundation/contracts/journal-types.json` | Rust delivery and the J-07 missing / illegal rejection binding are yet to be proven. |
| Background messages | `semantic/specs/01-foundation/contracts/background-messages.schema.json` | Rust delivery binding yet to be proven. |
| Device authorisation | `semantic/specs/04-device/contracts/device-authorization.schema.json` | Not compiled into Rust. The `device-protocol` package's generation script reads this file and writes the TypeScript copy `packages/device-protocol/contracts/device-authorization.schema.json`, from which the package's request and identity types are generated; the Rust engine and device embed none of it. |
| Deployment identity | `semantic/specs/05-sdk/contracts/deployment-identity.schema.json` | Not compiled into Rust. The same `device-protocol` generation script writes the TypeScript copy `packages/device-protocol/contracts/deployment-identity.schema.json`, and `packages/engine-sdk/scripts/build-identity-contract.mjs` writes the SDK copy; the Rust engine embeds none of it. |
| Reverse WS device access | `semantic/specs/05-sdk/contracts/device-endpoints.schema.json` | Rust delivery binding yet to be proven. |
| Admin interface | `semantic/specs/05-sdk/contracts/admin.schema.json` | Rust delivery binding yet to be proven. |
| Agent event stream | `semantic/specs/05-sdk/contracts/agent-stream.schema.json` | Rust delivery binding yet to be proven. |
| Request configuration | `semantic/specs/05-sdk/contracts/request-config.schema.json` | Rust delivery binding yet to be proven. |
| Admin UI static assets | The build outputs `dist/index.html`, `dist/admin.js`, `dist/admin.css` of `packages/admin-console` | The static-asset binding of the host release is yet to be proven. |

The compilation registered in this table can be verified from source. Acceptance of an installation package that leaves the development repository and acceptance on each target platform are evidenced separately. The host's `server.local_runtime` deployment configuration (CF-13) is configuration supplied at start-up, not a Rust engine delivery asset.

## 异常和边界场景

> 本表为机器契约值（场景的 `edge:` 字段引用它），在 edge 契约迁入 `contracts/` 之前保持中文。表上方的章节与下方各节的正文是英文权威。

| 场景 | 结果 | 约束 |
|---|---|---|
| 源码目录残留本地数据库、节点锁和运行时缓存 | Rust 引擎发布物排除这些数据，开发数据保持原样 | RT-02、RT-07 |
| 声明的运行时机器契约是符号链接或目录 | 在发布物替换前拒绝，保留已有有效发布物 | RT-09、RT-02 |
| 安装目录路径包含空格 | 启动器把宿主提供的路径作为文件路径处理，按实际就绪行交回连接信息 | RT-02、RT-05 |
| 运行时包首次安装后从独立目录启动 | 宿主指定的引擎正常启动，运行时数据只进入数据根 | RT-07 |
| 指定的引擎可执行文件不存在或无法执行 | 启动 Promise 拒绝并保留结构化错误。宿主继续运行，仅清理自动数据根 | RT-03、RT-05、RT-07 |
| 宿主给的设备可执行文件缺失、不是绝对路径、不存在、不是普通文件或是符号链接 | 引擎不启动本机设备，启动失败并明确报告该路径和原因，不从引擎所在目录、设备平台包或其他位置另找一个，引擎可执行文件旁边的文件也不运行。缺失和不是绝对路径在装载配置时拒绝，不探盘；其余在启动本机设备时拒绝，引擎不打出就绪行 | RT-02、RT-03 |
| 宿主未指定引擎可执行文件，且已安装当前平台的引擎平台包 | 启动器按 `process.platform` / `process.arch` 经入口包解析平台包中的可执行文件并启动 | RT-02、RT-03 |
| 宿主显式指定引擎可执行文件，且已安装当前平台的引擎平台包 | 以宿主指定的路径为准，不使用平台包中的可执行文件 | RT-03 |
| 平台包清单的平台或架构与当前不一致 | 不启动该可执行文件，按“指定的引擎可执行文件不存在或无法执行”一行处理，不改试其他来源 | RT-03 |
| 内嵌库升级失败或部署锁已占用 | 终止启动，不删除或重建库 | RT-10 |
| 宿主未指定引擎可执行文件，当前平台的引擎平台包也未安装或不可用 | 启动前报错，指出宿主指定（`executablePath` 参数）和当前平台的 `@anywhere-x/engine-<os>-<cpu>` 两个来源；不搜索 `PATH`，不查找约定位置，不使用同级源码或构建目录 | RT-03 |
| 子进程启动后超时没打就绪行 | 报告就绪超时，结束子进程并清理自动数据根 | RT-05 |
| 引擎启动即退（配置错、端口占用） | 交回实际退出码或退出信号，不拼入原始 stderr | RT-05 |
| 并发调用 `stopEngine` | 共用同一次停止及清理，全部等待同一实际退出结果 | RT-06、RT-07 |
| 子进程在 `stopEngine` 前已退出 | 不再等待旧的退出事件，返回真实结局并删除自动创建的私密临时配置目录 | RT-06、RT-07 |
| `stopEngine` 对已退出的进程 | 如实返回已退出，不报错 | RT-06 |
| `stopEngine` 后 SIGTERM 超时 | SIGKILL 兜底，返回实际退出方式 | RT-06 |
| 没给工作目录 | 用临时目录，停止时清理，不写包目录 | RT-07 |
| 调用方给出相对或尚不存在的数据根 | 相对路径按调用时宿主工作目录确定。启动前创建数据根，部署配置与引擎工作目录指向同一根。停止后保留调用方目录 | RT-07、RT-08 |
| `startEngine` 带了 `config` 又给了 `port` 参数 | 参数覆盖配置里的 `server.port`，就绪行按实际端口 | RT-08 |
| 已有部署配置文件的权限允许其他账户读取 | 覆盖内容前先收紧权限，新文件同样受限 | RT-08、RT-07 |
| `config` 里有拼错的段名/端口名 | 引擎部署配置校验失败，运行时入口报告启动即退 | RT-08 |
| 权威类型注册表缺失 | 引擎交付检查失败，不替换既有发布物 | RT-09 |
| 引擎发布物中类型注册表缺失或不合法 | 按 J-07 拒绝运行，由负责校验的环节报告错误 | RT-09、J-07 |
| 集群形态的依赖缺失 | 由引擎拒绝集群启动，单机形态不受影响 | RT-04 |

## Key trade-offs

- **A standalone engine process**. The child-process boundary isolates the lifecycles, signals and crashes of engine and product, and the SDK connects to the engine only through HTTP.
- **The host designates the executable**. The host delivers the engine for the target system and architecture and chooses the startup path. The Node runtime package can be released independently. When the host does not designate one, the engine comes from the npm platform package matching the current platform. In both cases the SDK does not go looking for an engine. The device executable is designated the same way and goes further: it is deployment configuration only, with no package fallback on the engine's side, because where a program sits on this machine is an installation fact and the engine has no second source to try. This is why the engine platform package carries the engine alone and the device executor has a platform package of its own (DV-33): a program that has to be delivered beside another cannot be replaced, moved or released on its own, and whatever is put in that place is what runs. Rejecting "the engine finds the device beside itself" costs the host one configuration key and removes both; rejecting "the engine resolves the device platform package itself" keeps one designated path, so a host that stages its own device executor, under its own name, is never overridden by an installed package.
- **Built-in prompts are compiled in at build time**. The released executable carries a determinate version of the prompt text, and at runtime there is no need to access the development tree.

## Glossary

| Term | Definition | Used for |
|---|---|---|
| Runtime entry | `startEngine` and `stopEngine` of `@anywhere-x/engine-runtime` | Starting and stopping the engine process on the product side |
| host | The product process that calls the runtime entry | Providing the engine executable path and the deployment parameters, the device executable among them |
| data root | The working directory of the engine child process | Deciding where relative data paths and the temporary configuration land |
| ready line | The complete line printed to stdout when the engine finishes starting, carrying the actual listening address | Deciding readiness (RT-05) |
