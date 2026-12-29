# 运行时分发

[English](runtime.md) | 中文

本章属于[服务接口规范](./README.zh.md)。约束写法与编号规则见规范总览。

<a id="runtime-distribution-1"></a>

## 运行时分发

`@anywhere-x/engine-sdk` 封装 HTTP 接口。只连接远端引擎的产品使用该包即可。
`@anywhere-x/engine-runtime` 提供 `startEngine` 和 `stopEngine`，用宿主交付或部署的 Rust 可执行文件启动本机引擎。运行时包依赖 `@anywhere-x/engine-sdk`，就绪后把连接信息交给 `AnywhereClient` 使用。

- **RT-01** 运行时入口只做进程管理：spawn 引擎子进程、等就绪、交回连接信息、
  停止。它不内嵌引擎、不做进程内调用、不缓存引擎状态——与入口层同一原则
  （只翻译不决策）。引擎与产品之间仍只经 HTTP 服务接口（本篇其余章节），
  运行时分发不产生第二条调用路径。
- **RT-02** 宿主负责交付适合目标操作系统和架构的 Rust 引擎可执行文件。`@anywhere-x/engine-runtime` 的 npm 发布物只含 Node 启动器的产物、说明和包清单。两个 SDK 包均不含引擎。引擎可执行文件只经平台包 `@anywhere-x/engine-<os>-<cpu>` 分发，引擎平台包只携带引擎可执行文件。设备执行器只经设备平台包 `@anywhere-x/device-<os>-<cpu>` 分发。引擎启动本机设备时，运行宿主在部署配置里以 `server.local_runtime.device_executable` 指定的可执行文件。引擎不得从自身位置推断设备执行器在哪：在自己旁边找设备执行器的引擎，离不开它就无法交付，而且那个位置上放的是什么就运行什么。设备与引擎是不是同一个设备协议，由设备启动后报的版本决定（DV-26），从不由文件在哪决定；宿主交付的设备执行器必须与引擎配对于同一设备协议。平台包经入口包 `@anywhere-x/engine` 以 `optionalDependencies` 进入 `@anywhere-x/engine-runtime`；未安装平台包时，启动器本身仍可安装和使用（只连接远端引擎的产品不需要本地引擎二进制）。宿主发布物不得包含开发数据库及其 WAL/SHM、节点锁、缓存、运行时数据、开发机配置或凭证。设备一侧，`@anywhere-x/device` 既是设备平台包的入口包，又是独立设备的 Node 程序：从平台包清单解析执行器的代码属于这个包，不属于别的包（Q-0078）。引擎必需资产按 RT-09 交付。
- **RT-03** 使用 `startEngine` 的 `executablePath` 指定引擎可执行文件。相对路径按调用时宿主工作目录解析。省略该参数时，从当前平台的平台包 `@anywhere-x/engine-<os>-<cpu>` 解析可执行文件：按 `process.platform` 和 `process.arch` 确定性解析，经入口包 `@anywhere-x/engine`；其清单的平台和架构必须与当前一致。这两个来源就是全部来源：宿主指定与平台包，顺序固定。宿主指定只经参数：没有任何环境变量指名引擎可执行文件，一个 Node 进程无法通过环境悄悄把引擎指向另一个可执行文件。两者都给不出路径，或指定路径为空或只有空白时，必须在创建数据根或子进程前拒绝启动，并指出这两个来源。不得搜索 `PATH`，不得在文件系统上按约定位置查找引擎，不得使用同级的源码或构建目录。不得枚举候选或回退到其他平台。平台包解析出的可执行文件不存在、无法执行，或其清单的平台或架构与当前不一致时，按“指定的引擎可执行文件不存在或无法执行”处理，不再尝试其他来源。引擎启动本机设备所用的设备可执行文件遵守同一原则，且只经部署配置（RT-08）：宿主只以 `server.local_runtime.device_executable` 指定它，没有任何环境变量指名设备可执行文件；对引擎而言宿主的指定就是唯一来源——引擎不得自行解析设备平台包，因此引擎启动的设备永远是宿主指名的那个。设备可执行文件的路径是这台机器上的安装事实，不是进程怎么跑，所以它是部署配置，不是 `startEngine` 的参数，也不是命令行选项。
- **RT-04** 未提供 `config` 时，启动器使用引擎的环境配置入口，并为子进程提供 `ANYWHERE_DEPLOYMENT=single` 作为默认值。宿主可通过 `options.env` 显式覆盖该值。`single` 使用 SQLite 和进程内总线，不连接外部数据库或 Redis。提供完整 `config` 时保留 `server.deployment_mode`，由引擎装配。`cluster` 所需 PostgreSQL 或 MySQL 与 Redis 由部署方提供，启动器不安装这些服务、不替换部署模式。
- **RT-05** 只在子进程 stdout 上收到换行结束、以 `Engine started: ` 开头且带实际 HTTP 监听地址的完整就绪行时才交回连接信息。超时或启动即退时拒绝启动，报告超时或实际退出码、信号，不猜端口、不重试。子进程的原始 stderr 不拼入公开错误，避免泄露配置和凭证。若指定的可执行文件不存在或无法执行，启动 Promise 必须保留操作系统的结构化 spawn 错误，宿主可捕获。失败路径等待子进程 stdio 关闭，仅清理自动创建的数据根。
- **RT-06** 停止先请求优雅退出（引擎现有语义：关 HTTP 服务、等后台推进收尾）；POSIX 使用 SIGTERM，Windows 使用 SDK 创建且仅父子进程持有的继承 stdin 控制管道，固定 shutdown 帧或父端 EOF 均进入同一停止边界，不新增 HTTP 接口、不读取请求环境命令。未确认退出且超过原有停止预算才强制终止。并发与重复 `stopEngine` 调用共享同一个停止结果，等待实际退出后返回，不提前报告完成。子进程已经退出或被信号终止时，如实返回退出方式并完成 RT-07 的临时目录清理。
- **RT-07** `dataDir` 指定引擎数据根及子进程工作目录。相对路径按调用时宿主工作目录解析，缺失目录启动前创建，调用方指定的目录和数据在停止或启动失败后保留。省略时使用临时目录，停止或启动失败后清理。SDK 包目录与 npm 缓存不得作为运行时数据落点。设备侧文件仍落在各自的 Device 数据根。
- **RT-08** `startEngine` 可接收与 YAML 同构的部署配置对象 `config`（`server`、`components`、`auth`）。提供对象时用该对象生成数据根内的 `engine-config.json` 并交给 Rust 引擎的 `--config`，不使用环境变量补齐部署配置。显式 `host`、`port` 参数覆盖对象里的对应字段。未指定端口时用 `0` 让引擎选择空闲端口。配置文件必须为单链接普通文件，符号链接、硬链接或文件身份变化必须在截断和写入前拒绝。新文件和被覆盖的旧文件均须在写入内容前限制访问权限。POSIX 仅当前账户可读写。Windows 以实际 owner 和 DACL 为准，仅当前账户及 OS 特权账户 SYSTEM、Administrators 可访问。配置中的密钥不得进入日志。
- **RT-10** 本地产品在启动内嵌引擎前调用 `upgradeEngineDatabase`，由同一个 Rust 可执行文件的 `db upgrade --sqlite <文件>` 取得部署独占锁、核验版本，仅在有连续增量时先备份再事务升级。失败不启动；无库留给正常启动初始化。普通 `startEngine` 不隐式升级，远端连接不调用该入口。
- **RT-09** 引擎运行所需的机器契约与资产由宿主随其 Rust 引擎交付。各项权威来源见下表。编入程序或随程序交付的派生物均须取自该来源，保持内容或生成关系可核对。交付不得从旧源码树或 SDK 包目录回退加载，不得复制任意 JSON、前端目录或运行数据。登记的必需资产缺失、非法、文件类型不符或路径经过符号链接时，生成或校验必须拒绝，且不得替换已有有效发布物。类型注册表的缺失与非法处理见地基 J-07。
- **RT-11** Linux 平台包的可执行文件要求的 glibc 不得高于产品安装脚本承诺的下限。下限是 2.28。需求从可执行文件自身读取：其 `.gnu.version_r` 节中最高的 `GLIBC_` 符号版本。暂存最高需求高于下限的 Linux 可执行文件必须在写入任何东西之前被拒绝，并指名该可执行文件和它需要的版本。完全不含 `GLIBC_` 版本的 Linux 可执行文件不是 glibc 消费者，不受本条约束。非 Linux 可执行文件同样不受约束。检查由每条打包路径都经过的暂存脚本执行，因此没有路径能打包未检查的 Linux 可执行文件，也没有消费者从名字、构建机或包版本推断下限。

<a id="delivered-assets-and-authoritative-sources"></a>

### 交付资产及权威来源

| 项目 | 唯一权威来源（相对仓库根） | Rust 交付绑定 |
|---|---|---|
| 引擎提示词 | `packages/engine/crates/engine-runtime/src/prompts/` 下的 `system.md`、`sub_agent.md`、`sub_agent_work.md` | 一份通用提示词和主、子代理各一份角色提示词通过 `include_str!` 编入 `engine-runtime`，随 Rust 可执行文件交付。 |
| 子代理进展 | `semantic/specs/03-tools/contracts/subagent-progress.json` | Rust Store 从权威文件编入。 |
| 设备操作 | `semantic/specs/04-device/contracts/device-operations.schema.json` | Rust 使用由权威契约生成的设备协议副本。 |
| 类型注册表 | `semantic/specs/01-foundation/contracts/journal-types.json` | Rust 交付及 J-07 缺失、非法拒绝的绑定待证。 |
| 后台消息 | `semantic/specs/01-foundation/contracts/background-messages.schema.json` | Rust 交付绑定待证。 |
| 设备授权 | `semantic/specs/04-device/contracts/device-authorization.schema.json` | 不编入 Rust。由 `device-protocol` 包的生成脚本读取，写出 TypeScript 副本 `packages/device-protocol/contracts/device-authorization.schema.json`，并由它生成该包的请求与身份类型；Rust 引擎与设备都不嵌入它。 |
| 部署身份 | `semantic/specs/05-sdk/contracts/deployment-identity.schema.json` | 不编入 Rust。同一个 `device-protocol` 生成脚本写出 TypeScript 副本 `packages/device-protocol/contracts/deployment-identity.schema.json`，`packages/engine-sdk/scripts/build-identity-contract.mjs` 写出 SDK 副本；Rust 引擎不嵌入它。 |
| 反向 WS 设备接入 | `semantic/specs/05-sdk/contracts/device-endpoints.schema.json` | Rust 交付绑定待证。 |
| 管理员接口 | `semantic/specs/05-sdk/contracts/admin.schema.json` | Rust 交付绑定待证。 |
| 代理事件流 | `semantic/specs/05-sdk/contracts/agent-stream.schema.json` | Rust 交付绑定待证。 |
| 请求配置 | `semantic/specs/05-sdk/contracts/request-config.schema.json` | Rust 交付绑定待证。 |
| 管理界面静态资产 | `packages/admin-console` 的构建产物 `dist/index.html`、`dist/admin.js`、`dist/admin.css` | 宿主发布物的静态资产绑定待证。 |

本表登记的编入方式可从源码核对。离开开发仓库的安装包验收和各目标平台验收分别取证。宿主的 `server.local_runtime` 部署配置（CF-13）是启动时提供的配置，不属于 Rust 引擎交付资产。

## 异常和边界场景

| 场景 | 结果 | 约束 |
|---|---|---|
| 源码目录残留本地数据库、节点锁和运行时缓存 | Rust 引擎发布物排除这些数据，开发数据保持原样 | RT-02、RT-07 |
| Linux 可执行文件要求的 glibc 高于 2.28 | 暂存前拒绝，不写入任何文件，指名该可执行文件和它需要的最高版本 | RT-11 |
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

<a id="key-trade-offs"></a>

## 关键取舍

- **独立引擎进程**。子进程边界隔离引擎和产品的生命周期、信号与崩溃，SDK 只通过 HTTP 连接引擎。
- **宿主指定可执行文件**。宿主按目标系统和架构交付引擎，并选择启动路径。Node 运行时包可以独立发版。宿主未指定时，引擎来自与当前平台匹配的 npm 平台包。两种情况下 SDK 都不负责寻找引擎。设备可执行文件的指定方式相同，而且更进一步：它只是部署配置，引擎这一侧没有平台包可回退，因为程序在这台机器的什么位置是安装事实，引擎没有第二个来源可试。引擎平台包只携带引擎、设备执行器另有自己的平台包（DV-33），原因就在这里：必须和另一个程序放在一起交付的程序，不能单独替换、单独挪动或单独发版，而且那个位置上放的是什么就运行什么。否掉“引擎在自己旁边找设备”，代价是宿主多写一个配置键，两个问题一并消除；否掉“引擎自己解析设备平台包”，保住了只有一条指定路径，自己暂存设备执行器、用自己的名字的宿主不会被一个已安装的包抢先。
- **编译时装入内置提示词**。发布的可执行文件携带确定版本的提示文本，运行时无需访问开发树。
- **glibc 下限从可执行文件读取，不从构建机读取**。Linux 可执行文件在哪台机器上链接，就需要那台机器的 glibc，除非工具链被告知否则；而产品的安装脚本向客户承诺一个下限。0.2.0 的 Linux 包在 x64 上要求 GLIBC_2.34、arm64 上要求 2.30，而承诺的是 2.28，于是一台 2.32 的主机装上了包却起不了监听。暂存脚本从 `.gnu.version_r` 读取需求并拒绝超过下限的，因此检查跟随字节，不跟随构建者的意图。否掉：检查构建机的 glibc 版本——它说明不了工具链实际链接了什么；只由发布流水线跑的 lint——`npm run pack:engine` 和 `npm run pack:device` 也是打包路径，检查必须覆盖它们全部。

<a id="glossary"></a>

## 术语表

| 术语 | 定义 | 用途 |
|---|---|---|
| 运行时入口 | `@anywhere-x/engine-runtime` 的 `startEngine` 和 `stopEngine` | 产品侧启动和停止引擎进程 |
| 宿主 | 调用运行时入口的产品进程 | 提供引擎可执行文件路径和部署参数，其中含设备可执行文件 |
| 数据根 | 引擎子进程的工作目录 | 确定相对数据路径和临时配置的落点 |
| 就绪行 | 引擎启动完成时打印到 stdout 的完整一行，带实际监听地址 | 就绪判定（RT-05） |
| glibc 下限 | 产品安装脚本承诺宿主具有的最旧 glibc：2.28 | 拒绝需要更高版本的 Linux 可执行文件（RT-11） |
| 符号版本需求 | ELF 可执行文件在其 `.gnu.version_r` 节中指名的最高 `GLIBC_` 版本 | 读取 Linux 可执行文件需要什么（RT-11） |
