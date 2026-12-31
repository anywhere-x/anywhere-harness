# Anywhere Harness

[English](README.md) | 中文

**Anywhere Harness 是一个通用的开源 agent 执行引擎。你定义产品，我们只提供底层执行能力。**

无论你做的是个人电脑上的单机应用、企业自建的业务系统，还是为客户托管 agent 的 SaaS 服务，都可以用同一套接口。你决定 agent 为谁工作、做什么、能用哪些资源。引擎负责调用模型和工具、等待外部答复、记录执行过程，并在故障后接着做。

**我们只把最难做对、最不容易随产品变化的部分留在引擎里。** 例如，节点故障后谁能接手，已经发出的命令能不能重试。至于什么时候启动任务、怎样才算达成目标，由产品方决定。[什么属于引擎？](docs/engine-design.zh.md)

**调用代理的也可能是另一个系统。** 构建服务可以在测试失败时自动提交诊断任务，工单系统可以直接消费结果。即使没人盯着聊天窗口，调用方也能核对执行记录、断线后续读进度。[为什么稳定可靠是第一步？](docs/engine-design.zh.md#enterprise-agents-often-run-without-anyone-watching)

**本地与云端同构。云端可通过增加无状态引擎节点横向扩展，单个会话也可以跨多台设备工作。**

“我电脑上能跑，为什么构建机上失败了？”代理可以在同一个会话里读笔记本上的源码，在构建机上重跑测试，再把两边的结果放在一起分析。即使两台机器上的项目都叫 `/work/app`，也能一眼看出操作的是哪一份：

| 设备 | 文件定位符 | 操作 |
|---|---|---|
| 开发者的 MacBook Pro | `file://macbook-pro/work/app` | 读取源码，检查本地改动 |
| 内网 Linux 服务器 | `file://linux-server/work/app` | 在构建环境里运行测试，读取失败日志 |

**云端引擎的宿主机不是代理的工作机。** 在个人电脑上，代理可以通过本机 Device 读写文件、运行命令。在云端集群里，同样的工具操作交给产品方授权的 Device，不能在引擎宿主机上就地执行。[为什么把推理与执行分开？](docs/engine-design.zh.md#the-engine-coordinates-the-device-acts) · [跨设备调用示例](docs/engine-design.zh.md#one-session-multiple-devices)

<a id="deployment-shapes"></a>

## 部署形态

| 形态 | 存储 | 消息总线 | 适用 |
|---|---|---|---|
| `single` | SQLite | 进程内 | 嵌在桌面应用或本机工具里，一个引擎进程 |
| `cluster` | PostgreSQL 或 MySQL | Redis | 增加无状态节点分担并发任务，节点故障后可跨节点接手 |

两种部署运行同一套 Rust 引擎，共用 HTTP + JSON + SSE 接口和 TypeScript SDK。产品方用同一套调用提交任务、订阅进度、答复审批和停止执行。

**无状态的是引擎节点，不是会话。** 执行流水和租约保存在共享数据库中，Redis 传递实时通知。新增节点可以直接参与认领待执行的工作，不必复制旧节点的本地文件。见[集群如何横向扩展](docs/engine-design.zh.md#scaling-out-with-stateless-engine-nodes)，以及[共享引擎的故障与升级成本](docs/engine-design.zh.md#why-share-an-engine-and-at-what-cost)。

<a id="quick-start"></a>

## 快速开始

只装两个 npm 包，在本机启动一个引擎，给它发一条消息：

```sh
npm install @anywhere-x/engine-runtime @anywhere-x/engine-sdk
```

```ts
import { startEngine } from "@anywhere-x/engine-runtime";
import { AnywhereClient, jwtAuth, noAuth, probeProductIdentity } from "@anywhere-x/engine-sdk";
const engine = await startEngine({ config: { server: { deployment_mode: "single", local_devices: "deny" }, auth: { allow_product_registration: true },
  components: { store: { type: "sqlite", config: { path: "engine.db" } }, message_bus: { type: "in_process" } } } });
const base = engine.baseUrl, anonymous = new AnywhereClient({ baseUrl: base, auth: noAuth() });
const product = await anonymous.registerProduct({ name: "My product" });
const { identity } = await probeProductIdentity({ baseUrl: base, privateKeyPem: product.private_key_pem, productId: product.product_id });
const client = new AnywhereClient({ baseUrl: base, auth: jwtAuth(product.private_key_pem, product.product_id,
  { productAuthVersion: identity.product_auth_version, productKeyVersion: identity.product_key_version }) });
const session = await client.createSessionNext({ request_id: crypto.randomUUID() });
await client.submitSessionInput({ session_id: session.session_id, request_id: crypto.randomUUID(), input: { kind: "message", text: "Say hello" },
  config: { agent: { model_policy: { model_id: "demo" } }, permission: { preset: "readonly_deny" },
    models: [{ id: "demo", name: "demo-model", provider: "openai-responses", base_url: "http://127.0.0.1:PORT/v1" }] } });
let page; const deadline = Date.now() + 30_000;
do { page = await client.readSessionTimeline(session.session_id); } while (!page.items.some(i => i.kind === "run" && i.outcome) && Date.now() < deadline);
console.log(page.items.find(item => item.kind === "assistant_message")?.text);
await engine.stop();
```

每个请求都由产品签名（CF-16），所以示例先注册一个产品。`startEngine` 从引擎的 ready 行读出监听地址，所以 `baseUrl` 不是猜的。`components`（`store` 和 `message_bus`）要显式给：不给的话引擎启动即退。模型要有 `id`、`name` 和 `base_url`，权限要给 `preset`。最后几行轮询时间线直到这次执行结束，30 秒后放弃。

示例指向一个本机端点，它讲 OpenAI Responses 协议，所以不需要账号和密钥就能跑。接真实供应商时见[执行配置](docs/integration/references/request-config.md)、[engine-runtime README](packages/engine-runtime/README.md) 和 [SDK README](packages/engine-sdk/README.md)。把 `base_url` 指向真实端点之前有两点要知道：SDK 在本地就拒绝明文的 `api_key`；而带 `api_key` 的模型——不管有没有用 `sealValue` 封存——目前会被引擎以 `INVALID_CONFIG` 拒绝。

```mermaid
flowchart LR
  product[Your product<br/>Node, Java or HTTP] -->|HTTP + JSON + SSE| interface
  subgraph engine[Anywhere Harness]
    interface[Interface<br/>HTTP routes, public read surface] --> orchestration
    orchestration[Orchestration<br/>runs, tools, permissions, subagents] --> kernel[Kernel<br/>one step: call the model, call tools]
    kernel --> facts[Facts<br/>journal, views, leases]
  end
  orchestration -->|device protocol| device[Device<br/>files, commands, working directory]
  facts --> store[(SQLite or PostgreSQL / MySQL)]
  orchestration -. notifications .-> redis[(Redis, cluster only)]
```

引擎只有三层——接口层、编排层、事实层——外加内核和端口，依赖只能向下。产品通过 HTTP 对接口层说话，看不到引擎内部：见[规范分层](#specification-layers)。

<a id="what-it-does"></a>

## 它能做什么

把模型接进来之后，引擎替你处理“让 agent 干活”这件事里所有和业务无关的部分：

| 能力 | 具体来说 |
|---|---|
| **推进一次执行** | 一个会话里的每一步——调模型、调工具、等结果、处理失败——由引擎按固定规则推进。模型报错会按统一预算重试，上下文满了会自动压缩，用户随时可以停。 |
| **调用工具** | 引擎自带核心工具（读写、编辑、查找、搜索文件，执行命令，跨设备复制文件）、后台进程管理，以及一整套子代理编排（派遣、续发、查看进展、停止、收发消息）。技能按需加载。你的产品可以再加自己的工具。 |
| **操作设备** | 文件、命令、Git 都通过“设备”这一层执行。本机设备和远端设备用同一套接口；一个会话可以让一部分工作在你的笔记本上跑，另一部分在构建设备上跑。 |
| **权限与审批** | 每个工具调用先过权限规则。可以配成“只读”“每次问人”“交给 AI 审”，也可以自己组合。子代理的权限永远不能超过派它的那个代理。 |
| **编排多个 agent** | 主代理可以派遣子代理并行干活、给运行中的子代理续发消息、等子代理回信。子代理有自己的模型、工具和权限。 |
| **恢复与回溯** | 每一步都写进流水（journal）。进程崩了、节点失联了，另一个节点能接手继续跑；用户可以回退到之前某一步重新来，或者从某一步分叉出一个新会话。 |
| **接入外部能力** | 支持 MCP 服务器（把第三方工具接进来）、钩子（在工具调用前后执行你的代码）、技能（按需加载给模型看的说明）。 |
| **观察执行过程** | 实时推送执行进展，支持断线续传、历史分页、搜索。产品只负责画出来。 |

模型侧支持 Anthropic Messages 和 OpenAI 系（Chat Completions、Responses）协议。

<a id="what-we-are-not"></a>

## 我们不是产品

这是最容易误解的一点，所以说在前面。

**引擎管一次工作怎么执行、怎么记录、怎么恢复。产品管谁可以发起什么工作、能用哪些资源、谁能看到结果。**

引擎里**没有**这些，而且是刻意的：

- **没有用户体系。** 引擎只认“哪个产品在调用”，不认“哪个人在用”。你的产品有自己的账号、团队、角色，不需要同步到引擎里再来一遍。两套记录必然漂移——产品已经把某人移出项目了，引擎可能还放他读历史。
- **没有会话目录。** 会话叫什么、属于哪个项目、谁置顶了，引擎都不知道。同一个会话可以多人同时看，每个人的排序和已读位置都不一样，这是产品的事。引擎只保证所有人看到的是**同一次执行**。
- **没有模型配置。** 引擎不维护模型目录，不存 API Key 的明文。每次请求带着“这次用哪个模型、怎么连”过来，引擎读到什么用什么。
- **不管理资源。** 设备、技能、MCP 服务器、钩子，定义都随请求走。引擎不扫描目录、不做发现、不预探测“这台机器现在在不在”。否则“服务端配置里没这台机器”会挡住一个完全合法的会话，而且每加一样东西都要改配置重启。

这样分工的代价是：**产品必须在每次请求里带全配置，并且自己做好鉴权。** 引擎仍然做产品隔离和工具权限检查，但“乙今天还能不能在这个项目里发言”只有产品能回答。

<a id="why-it-is-designed-this-way"></a>

## 为什么这么设计

引擎的设计由三条原则决定。每一条都是因为不要它就会出一类事故。

<a id="what-a-thing-is-is-only-what-its-producer-wrote-down"></a>

### 一件事是什么，只认生产方写下来的字段

“这个工具有没有副作用”“这条消息是什么类别”“这次失败是暂时性的还是致命的”——这些都由**产生它的一方**明确写成字段。使用的一方只按字段处理，不去猜。

不去猜的意思是：不按名字猜、不按正文内容猜、不按报错文本猜、不按“字段缺了”猜。

**为什么：** 同一件事如果让每个消费方各猜一遍，猜法一变，行为就悄悄变了。换一个消费方，可能理解出另一种意思。模型供应商返回的错误文本尤其不可靠——今天换个版本，解析就失效了。

<a id="facts-live-only-in-the-database-the-bus-only-says-come-and-look"></a>

### 事实只在数据库里，总线只负责“提醒去看看”

消息队列和缓存快，但会丢、会重、会乱序。所以**事实只存在数据库**：流水、视图、租约、去重记录。消息总线只传递“有活干了，回来看看”这样的提示，收到提示的一方必须回数据库重读再行动。

**为什么：** 事实放在会丢的地方，一丢就错。只拿总线做提醒，丢了最多让动作晚几秒，下一轮巡检会补上。用缓存做锁或计数，在网络分区时必然出现“两个节点都以为自己拿到了锁”。

<a id="one-run-keeps-one-view-in-memory"></a>

### 一次执行在内存里维护一份视图

引擎拿到一次执行的权利时，从数据库读一份快照进内存。之后每一步都用这份内存视图推进，只在每步提交成功后按增量更新。正常推进时**不再回读数据库**。

**为什么：** 一个会话跑几十上百步，每步都回读全部历史，数据库会被同一个会话反复读同一堆数据。改成内存视图后，数据库只管“写事实”和“出事时恢复”，读取压力和会话长度脱钩。

<a id="the-engineproduct-boundary"></a>

### 引擎和产品的边界

上面“我们不是产品”那一节，本身就是第四条取舍：**不在部署侧维护资源目录，不替产品做业务授权。** 换一种做法——引擎管用户、管会话目录、管模型配置——看起来“开箱即用”，实际上是把某一个产品的业务规则当成了所有产品的规则。

<a id="trade-offs-at-a-glance"></a>

## 取舍一览

| 我们选了 | 没选 | 代价 |
|---|---|---|
| 资源定义随请求走，引擎不存不发现 | 在服务端维护模型/设备/技能目录 | 每次请求都要带全配置；引擎不替产品记白名单 |
| 事实只在数据库，总线只做通知 | 用 Redis 做锁、去重和计数 | 多一次数据库往返；换来做的是故障下不出错 |
| 生产方声明，消费方不猜 | 消费方按名称、正文、报错推断 | 新增一类事情要先定义字段，不能“先跑起来再说” |
| 产品管业务授权，引擎管执行 | 引擎内置用户、团队、角色 | 产品要自己做鉴权，不能把引擎当权限中心 |
| 公开读面统一过滤 | 产品直接读引擎内部表 | 产品只能看到引擎声明公开的字段 |
| 单一 Rust 进程，多线程调度 | 每类工作一个独立进程 | 部署拓扑简单；需要在进程内约束各类在途量 |

<a id="going-deeper"></a>

## 深入了解

`semantic/specs/` 下的规范以中英成对文档维护。`docs/integration/` 下的产品接入手册只有中文。链接指向的文档是哪种语言，都写在表里。

| 想知道 | 读 |
|---|---|
| 怎么把产品接进来、SDK 怎么用 | [产品接入手册](docs/integration/README.md) |
| 引擎为什么不管用户、会话、模型——每条边界的完整论证 | [设计取舍：哪些事交给产品，为什么](docs/integration/references/design-decisions.md) |
| 三条原则的约束原文 | [全局原则](semantic/specs/01-foundation/principles.zh.md) |
| 接口契约 | [服务接口规范](semantic/specs/05-sdk/README.zh.md)及其[机器契约](semantic/specs/05-sdk/contracts/openapi.json) |
| 权限怎么配 | [权限规范](semantic/specs/03-tools/permissions.zh.md) |
| 设备与工具执行 | [执行设备环境规范](semantic/specs/04-device/README.zh.md) |
| 云端怎么部署 | [部署说明](deploy/README.zh.md)、[发布配置参考](deploy/configuration.zh.md) |

整个仓库的规范、约束和场景从[规范总览](semantic/specs/README.md)进入；每条约束有唯一编号，并且挂在可自动运行的证据上。

<a id="taking-part"></a>

## 参与开发

开发这个仓库有一套固定流程：**规范 → 场景 → 测试 → 实现 → 验证**。每条约束有唯一编号，每个改动先判断影响到哪些约束，测试声明自己证明哪条约束，门禁拦住不一致。

- **给 agent：** 从 [AGENTS.zh.md](AGENTS.zh.md) 开始。它规定了开发规则、测试顺序和交付门槛，并指向 `develop-harness` 技能——对齐需求、改规范、写场景、跑验证的工具都在那里。
- **给人：** 先读 [贡献指南](CONTRIBUTING.zh.md)，按里面的说明搭环境。
- **看全貌：** `node .agents/skills/develop-harness/scripts/serve.mjs` 打开语义地图，能看到每条约束的落实状态和所有未解决问题。

```sh
npm ci
npm run setup      # installs the toolchain and dependencies
npm run doctor     # confirms the machine is ready
npm run check -- --defer-windows   # specification–scenario consistency (on a Windows host: --defer-posix)
```

<a id="layout"></a>

## 目录布局

```
AGENTS.md                         development rules: the constraints for people and agents
semantic/                         semantic material: specification, constraints, scenarios, issue register
  specs/                          the specification: one directory per spec, one file per chapter, a unique number per constraint
    01-foundation/                kernel, runtime, journal, views, principles
    02-facilities/                leases, patrol, cross-agent delivery, nodes, notification
    03-tools/                     tool manifest, permissions, hooks, MCP, orchestration
    04-device/                    device, tool execution, background processes, sandbox
    05-sdk/                       HTTP interface, read views, machine contract
    06-conversation/              conversation display: data and optional views from token streaming to final entries
  scenarios/                      scenario stories: given, when, then
  issues/                         issue register
  wording.md                      wording alignment table
  checks/                         consistency checks specific to this project
.agents/skills/
  develop-harness/                development workflow tools: align, change the specification, write scenarios, verify, semantic map
  bilingual-docs/                 pairing rules and checks for bilingual documentation
packages/
  engine/                         the Rust engine and device executor (Cargo workspace); also holds the npm entry package @anywhere-x/engine
  device-protocol/                Device protocol types, validation and client
  engine-sdk/                     @anywhere-x/engine-sdk: API client and browser data layer
  engine-runtime/                 Node launcher for a designated engine executable
  mock-model/                     JSON scenarios for model tests
deploy/                           cloud image build, Compose and the configuration reference
```

<a id="packages"></a>

## 包

本仓库发布七个 npm 包，另有十二个由它构建而不放在某个目录里：平台包。装与你正在做的事相符的那一个，它会带进自己需要的其余包。

| 你要做的是 | 安装 | 它会带进 |
|---|---|---|
| 把一个产品接到在别处运行的引擎上 | `@anywhere-x/engine-sdk` | `@anywhere-x/device-protocol` |
| 在与你的代码同一台机器上启动引擎 | `@anywhere-x/engine-runtime` | SDK、入口包 `@anywhere-x/engine`，以及运行机器对应的 `@anywhere-x/engine-<os>-<cpu>` |
| 不用桌面应用，从 Node 或命令行运行一个设备 | `@anywhere-x/device` | SDK，以及运行机器对应的 `@anywhere-x/device-<os>-<cpu>` |
| 展示一段对话 | `@anywhere-x/conversation-skeleton` | `@anywhere-x/conversation-data`，再是 SDK |

平台包各只带一个可执行文件，别的什么都不带：引擎的那份带 Rust 引擎，设备的那份带 Rust 设备。`@anywhere-x/engine` 和 `@anywhere-x/device` 是入口包，读与 `process.platform`、`process.arch` 匹配的平台包的清单，指名其中的可执行文件；它们不会被单独安装，机器没有对应平台的包时会按名字说出来。它们在这里没有目录：`npm run pack:engine` 和 `npm run pack:device` 用先编好的二进制构建它们，做法见 [CONTRIBUTING](CONTRIBUTING.zh.md)。

`packages/` 下不在表里的包不发布：`admin-console` 被打进引擎，`mock-model` 和 `sdk-java` 在仓库内使用。

本仓库不设变更日志。被删除的公共成员改在这里按所属包登记：

- `@anywhere-x/engine-sdk`：`AgentTodo`、`AgentSnapshot` 的 `todos` 字段与 `TimelineResponse` 已不存在。产品仓的 `projection.ts` 仍从 `AgentSnapshot` 里 Pick `"todos"`；升级 SDK 后它的 `vue-tsc` 会在那一行报错，从 Pick 里去掉 `"todos"` 即可。运行时无影响：引擎从未输出过该字段。
- `@anywhere-x/conversation-data`：`TimelineSync` 的 `ingestPage`、`ingestRun`、`docs`、`setLive`、`setInbox` 已不存在。产品仓 `frontend/tests` 下仍有 10 个文件调用它们，改用 `setSessionState`、`reset` 或 `reproject`。

<a id="specification-layers"></a>

## 规范分层

引擎只有三层——接口层、编排层、事实层——外加内核和端口；依赖只能向下，依赖方向门禁负责抓住反向引用。

| 层 | 管什么 |
|---|---|
| 接口层 | 对外 HTTP：建会话、发消息、读视图、收通知、停止、归档 |
| 编排层 | 推进代理：工具与权限、运行设施、设备环境、分叉与回退、子代理 |
| 事实层 | 存事实并保证一致：流水与提交口、视图、投递、收件箱、配置校验 |
| 内核 | 一步步调模型、调工具；不碰数据库，不导入项目模块 |
| 端口 | 可替换的外部实现接口：存储、总线、模型供应商、设备 |

SDK 和前端能力在引擎之外，只依赖接口契约，看不到引擎内部。

<a id="glossary"></a>

## 术语表

- **规范（Spec）**：约束的原文；每条约束有唯一编号。实现以它为准。
- **约束编号**：形如 `L-09` 的唯一标识，永不复用。
- **场景**：一段人能读懂的故事（前提、经过、应该看到），声明它证明哪些约束；测试挂在上面。
- **机器契约**：规范旁的 JSON 文件，列出每条约束的检查方式和状态，以及接口的字段定义。
- **语义材料**：`semantic/` 下的全部内容——规范、契约、场景、问题和用词对齐表。
- **语义地图**：按语义材料、测试标记和代码路径现算出的每条约束的落实状态，加上问题登记。
- **执行（Run）**：从受理一条输入到抵达终态的一次执行。
- **流水（Journal）**：按顺序记下每一步发生了什么的持久记录；回退、分叉、归档和恢复都以它为准。
- **设备（Device）**：文件、命令和工作目录实际所在的地方，可以是本机也可以是远端。
- **权限预设引用**：`permission.preset`，由引擎按自己的表展开并留作显示的引用。
- **权限显示名**：`permission.name`，产品透传的模式标识，只用于显示；从不参与权限计算。
- **有效权限**：判定时实际使用的权限，即展开、合并显式配置并按父权限上限校验之后的权限。
