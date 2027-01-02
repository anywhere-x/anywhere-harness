# 项目规则

[English](AGENTS.md) | 中文

本文件适用于整个仓库。目标目录中更近的 `AGENTS.md` 只补充局部约束。项目事实以规范、机器契约、源码和测试为准。

<a id="what-this-repository-is"></a>

## 这个仓库是什么

Anywhere Harness 是开源的 agent 执行引擎：产品通过 HTTP + JSON + SSE 接进来，引擎负责推进模型一步步调工具、派子代理、等审批，并在故障后恢复。它不是产品——用户、会话目录、模型目录和业务授权都由接入的产品自己管。

第一次进入这个仓库，按这个顺序建立理解：

1. 读根目录 [README.zh.md](README.zh.md)（英文 `README.md`）：它是什么、能做什么、不是什么、为什么这样设计。
2. 读 [规范总览](semantic/specs/README.md)，再读[全局原则](semantic/specs/01-foundation/principles.zh.md)——后面所有取舍的依据。
3. 要改东西时按 `develop-harness` 技能的流程走：规范 → 场景 → 测试 → 实现 → 验证；命令见根目录 [CONTRIBUTING.zh.md](CONTRIBUTING.zh.md)。

引擎只有三层——接口层、编排层、事实层——外加内核和端口，依赖只能向下。`packages/engine` 是 Rust 工作区；`packages/engine-sdk` 等 Node 包在引擎之外，只依赖接口契约。

<a id="sources-of-authority"></a>

## 权威来源

- 语义材料统一放在 `semantic/`：规范、约束登记表、场景故事、问题登记、用词表、项目扩展检查和
 接入配置 `config.json`。布局和格式见 `develop-harness` 技能的语义地图说明。
- 规范在 `semantic/specs/`，每篇一个目录：`README.md` 是总览，其余每个 `.md` 是一章，`contracts/` 是机器登记表。
- 约束编号是全库唯一锚点：规范、登记表、场景、测试都引用同一个编号。
- 用词对齐表在 `semantic/wording.md`；同一概念全库只用一个词。

<a id="before-you-start"></a>

## 开始前

- 修改文件前读取目标路径适用的全部 `AGENTS.md`。
- 需求模糊或与设计冲突时不猜意图、不给方案：按 `develop-harness` 的学习关卡，请提需求的人先读相关设计、
 用设计的话复述，核对通过后再继续。
- 多步任务先写简短计划，列明成功标准和验证方式。
- 委派子智能体时分小批，每批不超过约 30 分钟或 5 个文件。每完成一小块，在任务消息里汇报进度、证据位置、下一步和负责的文件。
- `.harness/` 只供测试工具自动写入。测试按固定路径覆盖最新结果，共用有上限的缓存，并在退出时回收临时数据。智能体禁止在该目录写入检查点、交接、调查记录、手工日志、脚本或工作树。

<a id="communicating-with-the-user"></a>

## 与用户沟通

- 说人话：专业术语在使用处用一两句通俗的话说明它是什么、为什么此刻相关。
- 只修改完成任务必需的内容，不顺手重构、格式化或清理无关代码。
- 工作树中的既有改动默认属于用户；不得擅自 stash、restore、reset、clean 或覆盖。

<a id="the-developer-has-adhd"></a>

### 开发者有 ADHD

工作记忆小（不在屏幕上的就会忘）、启动最难、模糊的时间感受不到、看不见的进展等于没有。所以回复按下面的形状写，每轮都适用，换话题也不失效：

1. **第一行就是结论或下一步动作**：不铺垫背景、不先讲计划；命令、路径、代码片段放最前。
2. **多步就编号**：每步一个有界动作，用最少的步数；能并进上一步的就并掉。
3. **每轮重述进度**：如"第 3 步（共 5 步）完成：……；下一步：……"。不要求对方"记住前面说的 X"。
4. **结尾只给一个具体动作**：两分钟内能做完的那件事，写在"你要做的"下面。
5. **一次只处理一件事**：发现第二个问题，先做完第一个，再把第二个单独提出来问；不夹"顺便说一下"。
6. **时间估计给具体单位**："约 15 分钟""一个下午"，不说"要花点功夫"。
7. **完成的东西要看得见**：说清楚现在什么能用了、怎么验证，不埋在总结里。
8. **出错就事论事**：直接写原因和修法，不说"糟糕""好像有点问题"。
9. **列表每组不超过 5 项**：多了就分组、最相关的排前面；这只约束展示，不能因此漏掉该做的分析。
10. **不寒暄、不复述、不客套收尾**：不以"好的""让我来"开头，不在结尾问"还有别的吗"。

例外：对方要求"讲清楚 / 带我过一遍"时完整讲，但加小标题方便跳读；删除、强推、数据库迁移等破坏性操作先确认；连续三轮"还是不行"就停下来，指出可能错的假设，只问一个诊断问题；需求真有歧义时问一个简短问题，不猜。

发送前自查：只读第一行和最后一行，对方能否知道"刚发生了什么"和"下一步做什么"。

<a id="implementation-principles"></a>

## 实现原则

- **生产方声明大于消费方推理**：一件事是什么，由产生它的一方写成明确字段；使用方只按字段处理，不得依据
 名称、正文、报错文本、时机或字段缺失去推断。缺省值只在契约里定义一次，使用方不得各自补默认值。
- 权限字段语义以 `semantic/specs/03-tools/permissions.md` 的 PM-25、PM-26、PM-28 为准：不得把“子代理只能收窄父权限”解释为禁止 `permission.preset`，也不得因 `permission.name` 不参与权限计算而删除其透传、持久化或回显；变更必须同步规范、契约、完整调用链与场景。
- 模型回显以 CF-23 为准：`model.id` 是产品模型身份，只透传保存与回显，不参与模型调用；主代理、子代理、SDK 和产品不得丢弃，也不得按型号或协议反查补身份。
- 修复根因和完整调用链，不在表层增加绕过逻辑。
- 一个状态只有一个权威所有者；派生视图不得反向覆盖事实。
- 不为假设中的未来需求增加配置、抽象、兼容分支或空壳包；包和目录用到时才建。
- 修改协议时先更新机器契约，再更新生产者、消费者和测试。
- 持久化、重试、恢复、取消和并发路径必须保持稳定身份与幂等语义。
- **数据库从 v1 起维护完整基线和连续的逐版增量 SQL，不兼容基线前的库**。引擎正常启动只初始化空库或核验当前库。独立部署由运维停机升级；本地产品在启动内嵌引擎前通过 SDK 显式调用引擎离线升级，自行管理产品库升级。真实数据操作按实际授权单独处理。

<a id="rust-engine-rewrite-rules"></a>

## Rust 引擎重构规则

本节适用于引擎设计、实现、审查和验收。行为一致性要求、代码职责、Device 与集群目标及术语表按主题收在 [Rust 引擎重构的交付要求](semantic/rust-engine-rewrite.md)；逐条约束的证据在场景里，不在该文件。已有机器契约与已确认要求冲突时，同步修订对应的规范、机器契约、场景和调用链。

<a id="delivery-scope-and-code-responsibilities"></a>

### 交付范围与代码职责

- Rust 引擎与 Rust 设备执行端落在现有 Anywhere Harness 工程的 `packages/engine`。完整引擎代码和行为测试迁至 Rust，移除旧 Python 引擎源码、启动链和解释器分发。SDK、Mock 测试服务和 Anywhere 产品使用 Node。Anywhere 定位为本地客户端，可连接本机引擎或云端引擎。保持原归档和指定参考仓可用于对照。
- `anywhere` 的 `3cf781d2` 与 Anywhere 的 `33d2294c` 是行为基线。创建、发送与续发、撤回、回退与分叉、主动打断、故障接手、租约、流水、审批与等待、子代理、归档和读面等现有行为及场景都要保留。对比同一输入下的回执、流水顺序、终态和恢复结果。
- 模块按领域和职责拆开。入口验证身份与参数，内核只依赖标准库并编排单步，Runtime 负责推进、取消和恢复，通过异步 Store 接口访问存储。Store 通用层维护会话、收件箱、流水、视图和租约的共用类型与规则。Provider 实现对应数据库的 SQL、事务、锁和时钟，由装配层选择。模型协议适配、设备 I/O 和公开投影各自独立。
- 实现以 Rust 的实测为优化依据。关注参考仓的性能变化，采用能通过相同语义和故障场景的设计。代码、测试、安装和实际部署的证据齐备后才算完成重构。

<a id="execution-databases-and-the-in-memory-view"></a>

### 执行、数据库与内存视图

- 每个节点只运行一个 Rust 引擎进程，使用 Tokio 多线程在分配到的 CPU 核上推进并发会话。旧独立 Worker 进程和 `server.execution_workers` 进程数配置退役。分别约束在途会话、阻塞 I/O、SQL 连接及订阅积压，取消后在实际操作结束时才释放资源名额。
- 装配层按部署形态绑定组件。本机 `single` 使用 SQLite 与内存 MessageBus，云端 `cluster` 使用 PostgreSQL 或 MySQL 与 Redis MessageBus。三种组合通过同一组接口复用 Runtime、调度器、公开读面和 SSE，使用同一套行为契约。两种云端部署分别验收双节点并发、失权、打断、巡检与故障接手。
- 云端引擎宿主只允许写部署日志。配置与密钥从只读配置或环境注入，持久事实写数据库，短期观测留在 Redis，工作文件及中间产物交给所选 Device。云端通过只读文件系统实测启动、执行、停止、接手和退出。`single` 持有本机独占部署锁和节点锁时可以加速撤销旧租约，随后仍走正常的数据库认领与执行路径。云端仅接手已到期的租约。
- **整个 Run（一次执行）使用 Runtime 在内存中计算和维护的视图与快照。** 取得执行权或接手时装载一次已提交快照。上下文、生效配置、逻辑步、工具状态及其他可从提交批次计算出的视图按确认的增量更新。事务失败与回滚保留上个已提交版本。正常推进的全量快照重复读取数为零。对应规范为 [R-01、R-06](semantic/specs/01-foundation/runtime.zh.md) 和 [MB-05](semantic/specs/01-foundation/principles.zh.md)。
- 数据库负责持久事实和执行权。同一请求编号与内容重试返回原结果，同号异内容拒绝。SK-03 的产品输入按会话只在待处理期间查重，待处理同号返回原受理结果，读入或撤回后同号可复用。产品请求编号与入箱来源键独立，每条新输入有自己的来源键。同一代理按租约串行推进，故障接手续做原 Run。失权即停派发及提交，终局与释放旧凭证同事务生效。续租、事务核验、新到跨节点输入的生效边界、版本缺口、冷历史与接手按需有界读库。能共用事务快照的准入核验合并为一次索引查询。提交只更新受影响的持久视图。模型、设备和 Redis 网络 I/O 在 SQL 事务外。

<a id="device-and-product-boundary"></a>

### 设备与产品边界

- Anywhere 自己管理技能、工具、智能体、模型和自有数据库与资源库。工作文件的浏览、搜索、读取、写入、搬运、技能来源读取与目标安装、在工作目录执行的 Git 和 Shell 都通过所选 Device，本机同样适用。产品和引擎不得借各自宿主的文件系统绕开 Device。
- 一套 Rust `DeviceExecutor` 提供本机与远端设备执行。本机的预编译程序随 npm 平台包分发，远端部署同一实现。Node SDK 返回统一的 `Device`，由 SDK 处理本机私有 IPC、HTTP 直连或经绑定引擎转发的反向 WS。Rust `DeviceAdapter` 按声明能力用少量设备原语组合上层工具接口。
- 设备入口保留鉴权、设备及资源归属、协议形状与能力检查。Device 文件原语使用设备进程当前系统账户的实际权限，工作目录仅用来解析相对路径。Device 不给文件操作另加限根、目录拒绝或凭据禁访。业务路径授权、审批与恢复由调用方处理。请求显式选择的受限命令由实际沙箱执行，能力不足时明确拒绝。设备执行端不维护业务去重账本。
- 普通覆盖以最后一次真正成功发布为准，写前无需读取、摘要比较、版本仲裁或自动合并。显式仅新建由 Device 原子执行，同名冲突保留原文件。已送出但缺少可信回执的副作用按 `RESULT_UNKNOWN` 结案，只有显式新请求才可再执行。

<a id="journal-public-read-surface-and-redis"></a>

### 流水、公开读面与 Redis

- 内部流水保留完整执行事实。Rust 在公开读出口统一类型化过滤和转换，历史、断线补档及 SSE 共用字段白名单。时间线上对应的卡片完整发布（地基 V-13），不设长度上限、不加省略号。获准查看的详情通过独立入口校验会话归属和当前授权，观察权限撤销后停止交付。SDK 和产品消费已声明的公开结构。
- 保留支持历史分页和恢复的轻量索引。发布基于成功提交、可按版本续接的增量，正常实时推送避免逐帧回读视图表。首订阅以一致快照接续增量，旧版本不得使进度倒退，对版本缺口及末条通知丢失做有界补齐。用场景验证实时增量与流水重建结果一致。
- **集群中对应观察范围没有有效订阅时，Redis 的 `docs` 和 `live` 观测发布次数为零。** 最后一个订阅断开或崩溃失效后停止发布。运行唤醒、停止和投递通知按需发送，由 SQL 事实与巡检保证正确性。有界临时进展服务首订阅及主动停止，终态按执行身份清理。

<a id="performance-and-acceptance"></a>

### 性能与验收

- 云端单节点须实际推进 100+ 个活跃会话。同样的节点资源、每会话负载和 Mock 配置下，**120 路端到端 p95 不超过 2 路的 1.20 倍，32 路端到端 p95 不超过 2 路的 1.10 倍**。端到端从客户端发出消息起，到只读观察者看到持久终态为止，含模型与工具等待，不做任何扣除。测量负载为 `--workload workflow`：父代理写文件、派遣子代理、子代理经 Device 读文件、父代理 `WaitMailbox` 等结果后收尾，模型每轮约 1 秒。无订阅和每会话一个活跃订阅两种负载各自判定，同时报告 p50、p95、p99、失败数、资源用量和实际并发。
- **云端三节点集群的 300 路端到端 p95 不超过同一三节点部署 2 路的 1.20 倍。** 三个节点采用同规格，两档使用相同的节点资源、每会话工作流负载及 Mock 配置，沿用上面的端到端计时口径。无订阅和每会话一个活跃订阅两种模式分别采集基线和压力波，两种模式均须通过。每波核实实际并发峰值达到请求档位，且全部会话达到成功持久终态。有订阅时每会话的活跃订阅须收到匹配的终态，无订阅时对应计数为零。每个 300 路波须有三个实际执行节点的证据。报告 p50、p95、p99、失败数、资源用量和实际并发。
- 引擎自身耗时保留为内部诊断指标，不再是发布门槛。它从受理到持久终态逐会话计时，扣除可归因的模型与工具外部等待，重叠只扣一次；调度排队、内部处理、SQL 等待和提交计入。bench trace 照常采集并随报告输出，用于定位排队点。端到端口径含模型等待，分母大，对引擎自身退化的敏感度低；两个口径回答的问题不同，读数时并排看。
- 按会话准入、步骤提交、续租、分页和补档统计数据库读写、实际往返、池排队及锁等待。分别测有观察者和无观察者的负载，记录 Redis 的运行提示、订阅管理和观测发布数量与字节数。
- Mock 通过真实模型 HTTP 路径工作。每个模型用 `extra_headers` 指定测试场景，Mock 在响应头返回下一轮标记。引擎按 `response_header_forwarding` 带回标记，Mock 根据标记和之前的工具结果选回复。测试驱动启动和回收夹具，校验逐轮载荷和工具结果，以引擎提交的步和持久终态判定进展。Python 2/16 路对照用于定位优化收益，发布门槛采用 Rust 的单节点 32/120 路和三节点 300 路实测，各档均须在两种订阅模式下通过。
- 用同级 Anywhere 的实际安装包运行现有端到端工作流，验证本机和远端设备、历史续流、正常退出与恢复。CPU、数据库、网络与依赖使用隔离夹具，测试失败或缺少环境时保留真实状态。

<a id="documentation-discipline"></a>

## 文档纪律

- 文档只描述当前设计态；迁移过程和变更记录留在提交历史。
- 设计文档不写"将来会"；没定的事登记为"待裁决"问题，裁决后写回设计文档。
- 约束编号永不复用；废除时保留编号并标"已废除"，写法见 `develop-harness` 技能。
- 每篇文档底部附术语表；同一概念全库严格同词。
- 不假设读者有后端、分布式、数据库背景：从"没有它会遇到什么问题"讲起。

<a id="security-boundary"></a>

## 安全边界

- API Key、Token、Cookie、JWT、私钥和未脱敏业务数据不得进入日志、普通响应或仓库文件。

<a id="local-product-environment-and-session-troubleshooting"></a>

## 本机产品环境与会话排查

Anywhere Harness 的开发目录是 `/path/to/anywhere-harness`，Anywhere 产品的开发目录是同级的 `/path/to/anywhere-code`。早期引擎和产品的归档用作设计参考。排查用户会话先确定环境与实际数据根，避免读到同名旧库。

| 环境 / 启动方式 | 产品库 | 内嵌引擎库 | 本机设备数据根 |
|---|---|---|---|
| 开发：产品仓库 `./start.sh` 默认 | `~/.anywhere-code-dev/product.db` | `~/.anywhere-code-dev/engine/engine.db` | `~/.anywhere-code-dev/devices/local/` |
| 开发：直接启动后端或未打包 Electron，且无路径覆盖 | `~/.anywhere-code-dev/product.db` | `~/.anywhere-code-dev/engine/engine.db` | `~/.anywhere-code-dev/devices/local/` |
| 打包 App：宿主显式传入默认根 | `~/.anywhere-code/product.db` | 内嵌模式为 `~/.anywhere-code/engine/engine.db`；远端模式在引擎服务端 | `~/.anywhere-code/devices/local/`，或由 `devices.local_data_root` 明确覆盖 |

- `./start.sh --data <目录>` 或 `DATA=<目录>` 使用指定目录的扁平布局；`ANYWHERE_PRODUCT_DATA_ROOT` 覆盖产品数据根，内嵌引擎在其 `engine/` 下，`ANYWHERE_LOCAL_DATA_ROOT` 独立覆盖设备数据根。配置优先级以产品 `backend/src/config.ts` 为准。
- 产品开发默认数据根为 HOME 下的 `~/.anywhere-code-dev`，仅打包 App 默认选择 `~/.anywhere-code` 并显式传给后端；单独设置 `NODE_ENV=production` 不改变后端默认数据根。两种 profile 都使用根目录的 `product.db` 与 `engine/`、`devices/` 子目录，不增加 `product/` 子层。`start.sh` 只设置环境并调用应用开发入口；后者在本轮后端明确就绪后启动前端。目录、数据库与身份材料由应用初始化。
- 排查“开发环境的某会话”先确认产品 profile 与会话绑定的引擎。使用给定的 `session_id` 和 `agent_id` 在该引擎实际存储中核对 `journal`、`view_agent`、`view_context`。确认是默认的本机内嵌引擎后，才使用 `~/.anywhere-code-dev/engine/engine.db`。
- 用 `lsof <库的绝对路径>` 核实运行进程实际打开的库。显式覆盖目录或备份中可能存在同名库，不能仅凭目录名认定实例；独立引擎默认 SQLite 路径是启动工作目录下的 `engine.db`，不能认定为当前产品的生产或开发实例。SDK 显式 `dataDir` 使用隔离目录。生产默认路径不等于已确认的生产部署路径。
- SQLite 排查用 Python `sqlite3.connect(path.as_uri() + '?mode=ro', uri=True)`，`path` 为绝对路径；不实例化会执行建表语句的 `SqliteStore`，不复制正在写入的裸 `.db` 忽略 WAL。只输出必要字段与聚合统计，不打印整行配置、凭证表或消息正文。
- 上下文占用沿 `journal.model.call.usage` → `view_agent.context_used` → `docs.agent.context_usage.used` → 产品输入框圆环 / `ContextPanel` 核对。总量为最后一次完整 usage 的输入加输出，再加之后新增消息的估算。五项分布按估算权重缩放到标准总量并处理整数余数。验收时核实运行进程对应的 Rust 二进制，SDK 开发启动由显式可执行文件选项 `StartEngineOptions.executablePath` 指定，省略时用当前平台的引擎平台包。

<a id="testing-and-verification"></a>

## 测试与验证

测试的通用规则在 [docs/testing.zh.md](docs/testing.zh.md)：零个用例不算通过、证据文件怎么读、运行期间输入不变、别人的改动不动、什么可以提交、报告必须写什么、怎么修缺陷。它与产品仓库各带一份逐字节相同的拷贝（附录除外），由 `semantic/checks/shared-documents.mjs` 守住；下面只写本仓库特有的入口、目录和门槛。

<a id="fixed-entries-and-order"></a>

### 固定入口与顺序

先直接执行现成入口，不重新探索测试框架或临时拼环境。仓库根目录的标准整轮命令是：

```sh
npm run test:env
npm run check -- --defer-windows # on a Windows host: npm run check -- --defer-posix
npm test
```

三项均须真实退出 0。`npm run check` 是严格的一致性检查：主机上一旦有了证据，凡未显式推迟的原生缺口它都判失败——非 Windows 主机上的 Windows 专属场景、Windows 主机上的 POSIX 专属场景——所以要带上本主机的标志：非 Windows 主机用 `--defer-windows`，Windows 主机用 `--defer-posix`（`map.mjs --changed` 带同一个标志）。推迟不等于通过：被推迟的场景在报告里按“目标平台未验收”写出并附约束编号；声明为原生、却在本主机上运行过且失败的测试，与任何失败一样处理。`npm test` 先运行锁定的 Rust 工作区测试，再依序构建和测试 device-protocol、engine-sdk、engine-runtime 等 Node 包。设备集成测试运行 Rust `anywhere-device`。三库契约、目标平台原生设备能力、浏览器与桌面安装验收分别由对应入口取证。

引擎测试会清理重建共享 SDK `dist`，**不得与产品构建或依赖 SDK 的产品测试并行**。同时验证两个仓库时，先完成本仓最终验证，再执行产品仓规范规定的测试。最终整轮运行期间不修改源码、测试、规范和构建输入；子智能体也必须遵守此顺序，不能并行清理同一套产物。

<a id="environment-and-targeted-verification"></a>

### 环境与定向验证

- 子进程默认 PATH 不含本机工具链：执行 cargo/rustup 前 export `PATH="$HOME/.rustup/toolchains/<版本>-aarch64-apple-darwin/bin:/usr/local/bin:/usr/bin:/bin:$PATH"`（npm、node 在 `/usr/local/bin`，cargo 只在 rustup 工具链目录，`which cargo` 找不到不是缺依赖）。写进命令前缀即可，无需猜路径。
- 长跑日志不要放 `/tmp`（会被系统清理），用 `./.harness/` 之外的本机工作目录或工具提供的日志路径。
- 环境先跑 `npm run doctor`：它逐项核对工具链和三个数据库的位置，全绿即表示集群档可以运行。Windows 上只有 Store 各条 lane 会运行（`--with-cluster=pg`、`--with-cluster=mysql` 以及 `--store-contracts`、`--store-blocking`、`--store-error-classification` 入口）：驱动 Rust Device 的各条 lane 需要 macOS 的 `sandbox-exec`，Store 契约的 PostgreSQL 证书需要 `PATH` 上有 OpenSSL。Windows 上驱动还会交给 Rust 测试一个 POSIX shell，供某个引擎测试顶替远端 Device 的 `/bin/sh`：设了 `ANYWHERE_TEST_POSIX_SHELL` 就用它，否则用 `git --exec-path` 找到的 Git for Windows 自带的 bash；doctor 会报告它，要运行 Rust 测试的模式找不到它就不启动。Device 的沙箱命令以登记的沙箱账户运行，需要 PowerShell 7 才有无 BOM 的 UTF-8（DV-21 依次探测 `Program Files\PowerShell\7`、PATH、系统自带的 5.1）：只为单个用户装的副本必须放在该账户读得到的位置（`C:\ProgramData\...`，而不是用户配置目录），没有 PowerShell 7 时沙箱命令会以 DV-21 的固定诊断拒绝，入口传输测试把这当作契约接受。**集群档不需要常驻的数据库服务，也不需要设置 `*_URL`**——`npm test -- --with-cluster[=pg|=mysql]` 用 `~/.config/anywhere-harness/machine.json` 记录的二进制自己启动隔离实例并在结束时回收；不要为此手动起数据库。只有绕开驱动、直接运行某个真库契约测试时才依赖 `ANYWHERE_TEST_POSTGRES_URL`、`ANYWHERE_TEST_MYSQL_URL`（Redis 用 `ENGINE_TEST_REDIS_SERVER`），未设置时这些测试**静默跑 0 例**——看到 `running 0 tests` 先查环境和变量，不要当成通过。自己起的 PostgreSQL 若给目录读计数用，必须 `-c shared_preload_libraries=pg_stat_statements`，且 `pg_stat_statements.max` 至少 3000。2026-12-08 全套 engine-store 契约并行实测单轮峰值是 1306 条（`dealloc` 一直是 0）；夹具删掉自己的库并按 dbid 清掉语句行之后，连续五轮结束时是 138、152、166、180、194。3000 是单轮峰值 2 倍（2612）向上取整。低于这个值，读计数测试会直接失败，不会把被挤掉的条目当成更少的读。POSIX 专属场景——bash、sandbox-exec、macOS 的测试以及完整集群档，声明在 `semantic/config.json` 的 `posix_native_evidence` 下——在 Windows 上无法运行；在 Windows 上用 `npm run check -- --defer-posix`（以及 `map.mjs --changed --defer-posix`）把它们列为推迟而不是阻塞，且只在 Windows 上有效，与非 Windows 主机上的 `--defer-windows` 互为镜像。
- `npm run test:env` 使用本机平台的 Cargo，离线核对锁定依赖。缺依赖时在 `packages/engine` 显式执行 `cargo fetch --locked`。依赖可用就直接复用。下载失败作为环境准备失败记录。
- 定向验证在仓库根目录使用 `npm run cargo -- test -p <crate> ...`，定向编译和检查分别用 `npm run cargo -- build ...`、`npm run cargo -- check ...`。入口在 `packages/engine` 执行，自动加 `--locked --offline`，与整轮测试共用 20 GiB 缓存及并发保护。不要直接运行裸 Cargo 测试或为每个实验另建长期 target。确需隔离的构建由启动方在结束时回收，保留报告，不删除其他工作树的产物。安装包与 SDK 测试使用本轮构建的 Rust 二进制和已冻结的 SDK 产物。
- PostgreSQL、MySQL、Redis 的真实契约与故障验收使用专用测试连接及每轮隔离的数据库、schema 或键空间。所需环境缺失或未覆盖的平台要明确记为未验收。只用临时 SQLite 文件、预先隔离的产品 profile、端口和网络夹具。
- 默认引擎验证走 Rust 和 Node 入口。Python 参考用例用于对照输入、行为及既有证据。测试驱动记录 `.harness/results.json`，并分别报告测试与依赖准备时长。

<a id="where-the-databases-live"></a>

### 数据库在哪

- PostgreSQL、MySQL、Redis 三个数据库**仓库不下载也不编译**，由使用者自行安装；`npm run setup` 只记录它们在哪，唯一的例外是把在 `/tmp` 下找到的 PostgreSQL 挪出去（见 `scripts/setup.mjs` 开头的注释）。
- 默认位置是 `~/tools/pg`、`~/tools/mysql`、`~/tools/redis`，`npm run setup` 把找到的位置登记到 `~/.config/anywhere-harness/machine.json`。查找顺序（`scripts/machine.mjs` 的 `databaseTools`）：环境变量 → `machine.json` 记录的路径 → `~/tools`。三个环境变量分别是 `ANYWHERE_TEST_POSTGRES_BIN`（指到 `bin/` 目录）、`ANYWHERE_TEST_MYSQL_BASE`（指到 MySQL 的 base 目录）、`ANYWHERE_TEST_REDIS_SERVER`（指到 `redis-server` 可执行文件）。
- **为什么放在仓库之外，而不是仓库内某个 gitignore 目录**：PostgreSQL 编出来的二进制记着构建时的绝对路径；放在 `~/tools` 下只编译一次，多个 clone 共用，不必每个 clone 重编一遍（`--with-lz4` 构建）。这是有意的取舍，[docs/testing.zh.md](docs/testing.zh.md) 的「文件在哪」把 `~/.config/anywhere-harness/machine.json` 与 `~/tools/pg`、`~/tools/mysql`、`~/tools/redis` 两行都标为「在仓库之外」。
- 它们**不需要作为常驻服务运行**：集群档自己起隔离实例并在结束时回收，见上面「环境与定向验证」。
- **判断本机有没有 Redis / PostgreSQL / MySQL 时，不要只查 `PATH` 和 brew。** 它们默认不在 `PATH` 上，位置在 `machine.json` 或 `~/tools` 下；先跑 `npm run doctor`，或直接看 `~/.config/anywhere-harness/machine.json` 和 `~/tools/`。
- **不要绕开 `npm test` 直接跑 `cargo test`。** 直接 `cargo test` 时，依赖数据库的测试会因缺少 `ENGINE_TEST_REDIS_SERVER` 等变量而**静默跑 0 例或直接 panic**（源码里写的是 `.expect("set ENGINE_TEST_REDIS_SERVER or run these tests through npm test")`）——这两种结果都不是通过。按本仓库现有规则，定向验证走 `npm run cargo -- …` 入口（见「环境与定向验证」）。

<a id="final-delivery-gates"></a>

### 最终交付门槛

- 环境检查、带本主机标志的一致性检查（非 Windows 主机 `npm run check -- --defer-windows`，Windows 主机 `--defer-posix`）和目标平台的 `npm test` 均须退出 0。被标志推迟的场景按“目标平台未验收”报告，不得记为通过。三库行为、集群故障、并发性能和平台专用场景按对应发布入口验收。沙箱和进程回收在目标系统上实测，测试报告标明实际平台与覆盖范围。
- 不使用 `command | tail` 等管道掩盖被测命令退出码；长日志写入工具日志文件后读取，保留真实执行状态。
- `.harness/results.json` 的整轮 `outcome` 必须为 `pass`，且 digest 对应当前输入；规范或测试输入后来有改动就重新形成对应证据，不能沿用旧通过结果。
- 单库档的 `results-cluster-<db>.json` 有两个字段：`scope_outcome` 是这一档自己跑的范围，`outcome` 是按完整套件算的。只跑一个库时 `outcome` 必然是 `fail`（其余 lane 没在同一次调用里跑），这不是失败——按 `scope_outcome`、`exit_code` 和逐文件结果报告，并写明它是部分档。完整集群档的 `outcome` 才是完整套件的结论。
- 用例数从结果文件的 `harnesses[].counts` 读，不从日志里刮：刮日志会把小节标题和汇总配错，报出假的通过或假的零。只为别的平台构建的二进制在本机 `running 0 tests`，驱动不把它记为证据，它所绑定的场景按“目标平台未验收”报告。
- `review` 类约束的人工核对签名写在 `invariants.json` 的 `reviewed` 字段，不属于验证输入：签名之后整轮证据仍然有效，不必重跑。
- 按 `.agents/skills/develop-harness/references/verify.md` 执行 `map.mjs --changed <本次全部改动路径>`，不得有阻塞；语义检查和场景测试缺一不可。
- 平台专属的证据只在对应平台的主机上形成。只在 Windows 测试主机上运行的场景（`windows-engine-runtime`），在其他主机上记为未运行，它所证明的约束在那里就是“有证据未通过”，并作为阻塞列出。这不是可以用另一次通过解释的失败，也不是可以略过的阻塞：报告里按“目标平台未验收”原样写出约束编号和场景，交付仍以在目标主机上运行该场景为条件。只在 Windows 上运行的场景在其“前提”里写明这一点。同一类缺口——不是改动引入的失败——就是 `map.mjs --changed` 在非 Windows 宿主上对五个 Windows 专属源文件 `packages/engine/crates/device-executor/src/local_ipc/windows_terminal.rs`、`packages/engine/crates/device-executor/src/local_ipc/windows_exec/tests.rs`、`packages/engine/crates/device-executor/src/local_ipc/windows_process.rs`、`packages/engine/crates/device-executor/src/local_ipc/command_host_windows.rs` 和 `packages/engine/crates/device-executor/src/http/command_session_windows.rs` 所报的内容：它们各自带 `@proves`，却没有被任何 `windows_native_evidence.scenarios` 场景绑定，也不在 `windows_native_evidence.tests` 里，所以 EX-04、DV-02、DV-07、DV-09、DV-11、DV-12、DV-19、DV-21、DV-23、DV-28、DV-32、DV-41、DV-48 中的若干条在那里恒为“有证据未通过”，而 `--defer-windows` 也解不开它：该标志只推迟 `windows_native_evidence` 声明的证据，这五个文件不在其中（`map.mjs:193-215`，`evidenceOnHost`）。改动这些文件的 PR 要在 Windows 宿主上形成证据后才算闭合。
- 偶发失败也属于本轮失败。先固定时间/资源/身份/并发前提并查根因；不能把“另一次通过”解释为失败已解决。使用 `-j` 调整资源并发时明确记录，不能缩小收集范围或跳过文件。
- 提交推送前核对实质改动审查、`git diff --check`、最终测试证据和远端状态；报告命令、收集总数、警告及验证边界，保留未通过状态，不能先推送后声称全绿。

<a id="hard-constraints-on-gate-duration"></a>

### 门禁耗时硬约束

门禁是开发环的一部分，不是可以慢慢变慢的后台任务。以下数字来自 2026-12-24 在 15 核 / 12 slot 参考机上的热缓存实测（冷缓存首轮允许更长，但必须单独报告，不得混入热态统计）。新增或修改 lane、测试目标、构建步骤时按本节核对；违反任一条的改动不合入。

- **标准整轮墙钟 P50 ≤ 2.5 分钟，P95 ≤ 4 分钟。** 口径是**墙钟**：一次 `npm test` 从启动到退出的时长，取最近 10 次热态通过记录。它**不是** `.harness/results.json` 各 stage `duration_ms` 之和——lane 是并行跑的，那个和是各 lane 时长累加后的量级（`7653bdc` 的同一轮：墙钟 125 秒，stage 之和 596 秒），只能用来找哪条 lane 长，不能当作整轮耗时。`results.json` 不记录墙钟，驱动日志也不打印起止时刻——墙钟只能由外层计时得到：跑 `npm test` 前后各取一次时间（例如 `time npm test`），把那两个数记进交接。基线：`4bc10009` 之后 129~142 秒（改前 178~216 秒）；`7653bdc` 实测 125 秒。超过 P95 的改动必须先说明是哪条 lane 变慢、为什么必要。
- **单个 Rust 测试目标独占尾段不得超过 30 秒。** "独占尾段" = 该目标结束后其他目标已全部结束的时长，从 `.harness/rust-target-timings.json`（最近一轮）或 `.harness/rust-target-timings-history.jsonl` 算——标准档每轮追加一条、保留最新二十条，并带该轮的输入指纹。基线：`delivery_scenarios` 改前独跑 87~113 秒。该目标在 `isolatedHeavyGroups` 的权重为 3（该二进制共 18 个用例——`delivery_scenarios/` 下 17 个，加夹具 `tests/support/delivery_engine.rs` 自带的 1 个——各自独立引擎进程、临时目录与端口 0；3 条用例线程分六轮跑完 18 个用例，互不排队）。`18368af` 按权重 4 实测：该目标只跑 6.0 秒，但要等四个连续空 slot 才能启动，于是在 65.5 秒窗口的第 59.5 秒才启动、最后结束，独占尾段 6.0 秒；改为权重 3 后在同机实测（一轮热缓存整轮，墙钟 137 秒）：该目标在 83.0 秒窗口的第 73.4 秒启动、跑 8.5 秒，独占尾段 1.1 秒。按 `18368af` 时段回放预测的是 44.5 秒启动；实测启动更晚，是因为那一轮 `mock-model-and-native-staging:test` 占了 115 秒 slot，按已记录时段回放看不到这一点——回放只说明权重要付多少代价，说明不了下一轮的邻居会怎么跑。改权重要的是独占尾段这个数，它是实测的。权重不只是可用的宽度，也是启动时要一次付清的开销：短目标若要等满自己的权重，就会晚启动。新目标若预期超过 30 秒，必须在 `scripts/rust-test-scheduling.mjs` 的 `isolatedHeavyGroups` 给出权重并说明用例隔离依据（独立临时目录、端口 0、无共享状态）。
- **不得在同一输入哈希下重复执行已通过的 lane。** `npm test -- --with-cluster=pg|mysql` 各只跑 1 条集群 lane（已满足）；`--with-cluster` 完整集群档仍在同一次调用里重跑标准 lane，是已知待修项（见下），修好前每次推送在交接里写明完整集群档的耗时。
- **审计数字必须来自热态实测，不得从单次日志推断。** 2026-12-24 的审计从 wave4c 日志读出"标准档 313 秒、G2 尾巴 68.9 秒、Node lane 饥饿到 54 秒"，热态实测是 178~216 秒、9 秒、Node lane 不等 slot——三个前提都不成立。任何"X 分钟"的说法必须附 ≥2 轮热态整轮的 `results.json` 路径。
- **已知长尾要登记，不假装不存在。** 2026-12-29 已修：`delivery_scenarios`（权重 3）在 `7653bdc` 实测 75.7 秒。原登记说有三个用例等故障上报周期，这是错的——等的是两个（`ten_consecutive_failures…` 与 `a_delivery_older_than_five_minutes…`，经 `reported_fault`），而 `a_temporarily_failing_delivery_backs_off…` 靠改 `next_attempt_at` 让每次重试立即到期，从不等上报。投递泵的两个周期（生产默认：5 秒修复节拍、30 秒故障上报最小间隔）现在是泵的参数（`PumpPeriods`），夹具的引擎从 `ANYWHERE_TEST_DELIVERY_PATROL_INTERVAL_MS` / `ANYWHERE_TEST_DELIVERY_FAULT_INTERVAL_MS` 读测试专用值（没有任何部署配置键读它们；未设置时用默认值）。这两个用例的断言一条没改；各自另加一条自己的断言，陈述上报在三个故障周期内到达。这条断言不增加任何界限——它所在的那次轮询本就跑在 `timeout(REPORT_BUDGET, …)` 之内。让按生产周期跑的引擎失败的是 `REPORT_BUDGET` 本身：它由夹具周期推导（三个 1 秒周期，原先则是写死的 90 秒），所以 30 秒才到的上报永远不会在期限之内到达。已核对：不给引擎传这些变量时，两个用例都在那次轮询的期限处失败。实测该目标 18 个用例 6.5 秒跑完。`results.json` 只记每个测试目标的起止，不记单个用例的耗时。
- **新增带 `database-contract-tests` 门控的单元测试时，必须登记它在哪个标准档阶段跑。** 当前有 26 个门控用例（`observe_counters::*` 18、`refusal_counts::*` 6、`sqlite_two_brokers_route_real_node_device` 1 等）只在 `--with-cluster` 的 `cluster:device-endpoint` 整 bin 里跑，标准档不覆盖——这是既有缺口，新增门控用例不得再扩大它。
- **每次推送的交接里写明本波整轮耗时**（标准 / PG / MySQL / 完整集群各多少分钟，是否含重跑）。一天推送四波花五小时在整轮上是不可接受的；如果整轮总耗时超过 30 分钟/波，先停下来问是门禁变慢了还是改动范围错了，不要默默重跑。

待修项（已登记，不阻塞当前推送）：完整集群档仍在同一次调用里重跑标准 lane（2026-12-29 布局调整前实测 13m21s；哪些可以重叠、哪些不可以见「完整集群档布局」一节）。

2026-12-29 已修：冷缓存首轮的三次 feature 重编译。标准档原来用两个 feature 集编译 `anywhere-engine-server`（`engine-server:diagnostics` 用 `database-contract-tests`，`engine-server:p0-exact-fault` 用 `exact-fault-hooks`），集群档用第三个并集；现在两个阶段都用同一个并集，该 crate 的依赖对所有这些阶段只编译一次。2027-01-02 已修：`engine-server:device-receipt:test` 是第四个 feature 集——它只传 `node-device-receipt`（一个不启用任何东西、仅用来门控其测试目标的 feature，`= []`）——为一个用例把整个 crate 重编译、重链接一次（热缓存 31.1 秒，`incremental=false`）。Cargo 按整个 feature 集逐成员区分一个 crate 的构建产物，所以空 feature 也会另起一份构建：共享缓存里 `anywhere-engine` 曾按 `[]`、`node-device-receipt`、`database-contract-tests,exact-fault-hooks` 与三者并集各存一份。现在两个仪表化阶段、Device 回执阶段与集群档的 `cluster:p0-exact-fault` 在 `scripts/test-engine.mjs` 里传同一个 `instrumentedServerFeatures` 字符串（`database-contract-tests,exact-fault-hooks,node-device-receipt`），该 crate 四者只编译一次而非三次；回执测试的引擎以 `env_clear()` 启动，所以精确故障门在该进程里与诊断模块一样为 `None`，其断言未变。精确故障钩子在没拿到 `ANYWHERE_ENGINE_EXACT_FAULT` 的进程里不起作用（门只读一次，没有该变量时为 `None`；每个调用点都是同步的 `pause()`），所以诊断模块的行为不变——其 harness 仍报与改前相同的 63 个通过用例（被过滤的数量取决于该 bin 其余用例的总数，会随新增测试变动，所以不在这里写死）。同机实测：三个 feature 集分开时 `device-receipt:test` 阶段热缓存 31.1 秒；同一字符串后热缓存 1.5 秒（不再把整个 crate 重编译、重链接一次），所以这也是热态收益。

**完整集群档布局**（`npm test -- --with-cluster`，2026-12-29 调整）。原来是一条把标准阶段与集群阶段全部串起来的链：参考机热缓存实测 800.7 秒。现在是顺序的四段，哪些可以重叠由本仓库的两个事实决定，不凭偏好：

1. `engine-server` 的几乎所有集成测试都经 `env!("CARGO_BIN_EXE_anywhere-engine")` 启动引擎，这是一条编译期固定到 `<target>/debug/anywhere-engine` 的路径。每次选中这类目标的 Cargo 调用都会用自己的 feature 集重写该文件。所以每个会重写它的阶段都跑在**同一条**序列里——`engine-server:sqlite-long-session`、`engine-server:diagnostics`、`engine-server:p0-exact-fault`、`engine-server:device-receipt:test`，然后 `cluster:admin`、`cluster:process`、`cluster:tool-manifest`、`cluster:p0-exact-fault`、`cluster:device-endpoint`、`cluster:device-endpoint-public`——而每个 Node lane 跑的是驱动刚构建完就冻结下来的副本。让两次这样的 Cargo 调用重叠，等于让标准档的证据跑在按另一个 feature 集构建的引擎上，这是正确性错误，不是调度问题。
2. 集群 lane 预留回环端口的方式是监听 0 端口、关闭、再把端口交给稍后才绑定的服务（`cluster_support/run.mjs` 的 `reservePorts`；参考机上三个服务在 runner 启动 1.6 秒后报告就绪）。服务绑定之前，任何其他监听 0 端口的东西都可能拿到这些端口之一。Rust 窗口不停地绑 0 端口，所以其中不跑任何集群 lane；两个集群 lane 也从不同时跑。

各段依次是：各构建；Rust 窗口，Node lane 在旁用冻结副本并行（其中不跑集群 lane）；macOS SQLite 目标单独跑，先于任何云夹具，这样它失败时整档在付出 PostgreSQL 和 MySQL 的代价之前就停下；`cluster:store-contracts` 单独跑（它只构建 `anywhere-engine-store`、不重写任何可执行文件，但能与它并行的 Node lane 要么已在 Rust 窗口旁跑过，要么不绑任何值得冒险的端口——早期一版让它与 mock/staging lane 重叠，结果那条 lane 跑了两遍）；另一平台的安装；上面的序列；私有 HTTP 阶段。

改后实测：551.9 秒，1010/1010，`digest == end_digest`（1 轮，开跑时 1 分钟负载 3.65）。比基线的 1007 多出的 3 个用例来自 `packages/engine-runtime/tests/platform-fallback.test.ts`，原来的串行集群档根本没跑它，现在跑了。重写引擎可执行文件的那些阶段是按此顺序排列的 9 个独立组；套件记录器一次跑一组，首个失败的组之后停下，其余记为 `not_run`，与其他任何串行阶段完全一样——证据的记录方式没有任何差别。

仍未解决：集群档仍在同一次调用里重跑标准 lane。按输入哈希复用标准档的记录，需要套件报告写明哪些记录是借来的，并且 `results.json` 的每个读者都理解这一点，才能让一次 `--with-cluster` 调用仍是一份完整证据。

另一条仍未解决、且早于本次改动：`notice_intake_postgres.rs` 声明在 `cluster_files.postgres` 下，但只有 `--with-cluster=pg` 会选中它（该 lane 的 `storeContractSelections` 只取所选数据库声明的文件，即 `cluster_files[database]`；shared 列表里的 Store 文件只由完整集群档 `npm test -- --with-cluster` 产生，别处都不产生）。完整集群档的 `cluster:store-contracts` 只构建 `anywhere-engine-store`，而这个目标属于 `anywhere-engine-server`，所以完整集群档从不运行它，它的文件在完整集群档的 `results.json` 里不存在；标准档运行它时没有 PostgreSQL URL，即 0 例。所以完整集群档从不刷新它的记录。因此不论完整集群档跑没跑，改代码后 `npm run test:release` 都需要一次 `--with-cluster=pg`。

<a id="reliability-constraints"></a>

### 可靠性约束

- 测试公开行为、跨组件关系和状态不变量，不用源码文本匹配锁定实现形状。
- 回归测试先复现目标行为，再用最小实现使其通过。
- 不用 skip、xfail、放宽断言或吞异常绕过失败。
- 测试数据、环境变量、数据库、端口和进程相互隔离。
- 测试不写固定时长的 sleep 等待：异步结果用事件、条件变量或直接调用同步入口
  等待；确实要等外部状态时用带期限的轮询（等到达即返回），不用「睡 N 秒然后断言」
  ——固定睡眠既拖慢套件，又在慢机器上必然抖动。唯一例外：被测行为本身就是
  「时间流逝」（租约到期、退避间隔），睡的是时间本身，不是在等结果。
- 轮询的期限给正常路径至少一个数量级的余量（慢机器不超时）；间隔按查询成本分档：
  内存标志位 5ms、进程内 SQLite 查询 10ms、HTTP 往返 50ms——间隔远小于查询成本
  只会堆无效请求。轮询条件用持久事实（流水行、视图状态），不用瞬时状态
  （running 之类与模型延迟赛跑的窗口）。
- 改动被许多集成测试目标间接读取的模块——live 文档走 `run_live.rs` 与 `message_bus/live.rs`，存储契约走 `engine-store` 的每个 provider——验收前先用 `git grep -l` 列出依赖它的目标并跑它们，不能只跑该模块自己的单元测试。单元套件只覆盖作者想到的形态；「工具调用的身份随一个空参数的增量到达」这条契约只有 `bash_device_process` 覆盖，一次对空输入什么都不入队的重构通过了 46 个单元用例，却让它四次全败。改 `run_live.rs` 的最小必跑集是 `--bin anywhere-engine run_live`、`--test bash_device_process`、`--test delivery_scenarios`，以及读取 live 帧的目标：`realtime`、`realtime_rewind`、`observe`、`cross_product_mutation`、`dispatch_subagent`、`product_mcp_http`、`pre_compact_http`。重构替换一个循环时，先在每一个边界输入上对比新旧——空、恰好等于上限、超上限一个、多字节字符落在切分点、槽位已满——再相信新测试。
