# 术语表 / Terminology

本表约定 Anywhere Harness 公开文档的中英术语统一译法。翻译任一文档前先读本表；表里有的词必须按表走，表里没有的词不得当场自创译法（见[翻译规则](translation-rules.md#terminology)）。已有规范中的用词以 [`semantic/wording.md`](../../../../semantic/wording.md) 为准，优先于本表：本表只补充公开文档需要的英文名，不改写规范用词。

**通用规则 / General rules**

- “中文”列是中文译文的正文默认用词；该列若写的是英文，则中文正文保留英文不翻译。
- 代码值、字段名、枚举值、约束编号、包名、HTTP 路径、数据库字段一律不翻译，原样写在代码体里。
- 本表自身中英双语、自成对照，不参与配对检查（见[配对规则](pairing-contract.zh.md#范围与排除)）。

## 核心术语 / Core terms

| English | 中文 | 说明 / Notes |
|---|---|---|
| engine | 引擎 | Anywhere Harness 的执行服务。 |
| Runtime | Runtime | 不翻译。负责推进、取消、恢复和端口装配的执行层。 |
| journal | 流水 | 持久执行事实；其余视图都从流水算出。不要译作 log、history、stream。 |
| view | 视图 | 提交事实的公开投影，由流水增量折叠得到。 |
| lease | 租约 | 执行权租约；凭证失效后旧持有者无法写入。不要译作 lock。 |
| takeover | 接手 | 租约失效后由另一节点继续原执行。 |
| Device | Device | 实际执行文件和命令的环境；中文正文保留 `Device`。统一接口的概念，不是某个部署形态的实现。 |
| workspace | 工作空间 | Agent 使用的工作目录对象。 |
| `RESULT_UNKNOWN` | 结果未知 | 不翻译代码值；中文正文首次出现写“结果未知（`RESULT_UNKNOWN`）”。指已送出但缺少可信回执的副作用。 |
| product | 产品方 | 使用 Harness 的产品；不要译作 vendor、customer。 |
| conventional configuration plane | 常规配置面 | 只用于解释常规产品架构。 |
| conventional runtime plane | 常规运行面 | 只用于解释常规产品架构。 |
| subject | 主体 | 权限规则里“主体字段 / 主体收窄”的主体。 |
| intake point | 读入点 | 收件箱读入发生的时刻；收件箱读入本身是 intake。 |
| redact first, then truncate | 先遮后截 | 模型输出脱敏（CF-30）的顺序。 |
| cap check | 判停 | 预算到达上限的检查。 |
| ingress protocol | 入口协议 | — |
| egress protocol | 出口协议 | — |
| observation cursor | 观察游标 | — |
| paging cursor | 分页游标 | — |
| history generation | 历史代号 | — |
| live preview | 实时预览 | — |
| opening screen | 首屏 | 时间线最先加载的那一屏。 |
| disconnected catch-up | 断线补档 | 重连后按版本补齐。 |
| wind down | 收尾 | 执行结束后整理资源；避开 stop（停止）。 |

## 执行与身份 / Execution and identity

| English | 中文 | 说明 / Notes |
|---|---|---|
| Run | 执行 | 指“一次执行”时；`run_id`、`run.started`。不要译作 task。“执行权 / 执行租约 / 执行主体”里的“执行”不是一次 Run，沿用 execution right / execution lease / executing subject。 |
| step | 步 | 逻辑步；`step.started`。不要译作 turn、round。 |
| session | 会话 | 一个主代理加上它派出的全部子代理。 |
| agent | 代理 | 会话里的一个执行者。 |
| main agent | 主代理 | 会话里由产品创建的那个代理。 |
| subagent | 子代理 | 主代理派遣出的代理。 |
| reasoning level | 档位 | 模型的思考档位，`models[]` 里的可选字段。译 level，不译 tier、grade：代码字段是 `thinking_level`，`model.id` 的格式串写作 `model-id:level-id`。 |
| selection tier | 档（选模规则） | 派遣子代理时选模规则的档：自动选择档、固定模型档、继承主代理并固定两档。这是“选模方式”的档，不是思考档位，译 tier、不译 level。原文写作“档”而非“档位”。 |
| automatic-selection tier / fixed-model tier / inheriting tier | 自动选择档 / 固定模型档 / 继承主代理并固定两档 | `selection tier` 的三个具体档。首个有规范英文先例（SA-17）；后两个按同一构词，不自创别的说法。 |
| tier | 档（量词） | 其他按档划分的事物：工作区两档 workspace tiers、判定层 decision tier、中间缺一档 a tier is missing。按事物本身定译。 |
| dispatch | 派遣 | 主代理创建子代理的动作。 |
| inbox | 收件箱 | 尚未读入的消息。概念不叫 mailbox；`WaitMailbox` 只是产品可见的工具名。 |
| intake | 收件箱读入 | 把收件箱里的消息读入上下文。 |
| inbox wait | 收件箱等待 | 执行卡在等待收件箱新内容上。 |
| block / suspended | 挂起 | 执行中的一种：这一步卡在审批或等待上没结束，执行权已释放。不是空闲。 |
| approval | 审批 | 需要人确认的挂起。 |
| wait | 等待 | 需要外部结果的挂起。 |
| compaction | 压缩 | 用摘要替换部分上下文。 |
| rewind | 回退 | 不要译作 rollback、undo。 |
| fork | 分叉 | 从某个位置复制出新的会话分支。 |
| archive | 归档 | 不要译作 pack、snapshot。 |
| withdraw | 撤回 | 不要译作 revoke、recall。 |
| stop | 停止 | 终止一次执行。 |
| interrupt | 主动打断 | — |
| delivery | 投递 | 跨代理投递。不要译作 relay、forward。 |
| wake | 推进与唤醒 | 调度代理继续执行。 |
| patrol | 巡检 | 周期性检查到期租约与待办投递。 |
| out-of-band notification | 对外异步通知 | 不保证送到，也不保证顺序。 |
| request id | 请求编号 | 幂等重试的身份；同号异内容拒绝。 |
| idempotent | 幂等 | 同一请求重试返回原结果。 |
| binding digest | 绑定指纹 | 场景与测试之间的摘要；故事一改就失效。 |
| code digest | 代码指纹 | 完整源码、测试和规范正文的摘要。 |

## 设备、权限与工具 / Device, permissions and tools

| English | 中文 | 说明 / Notes |
|---|---|---|
| Device primitive | 设备原语 | Device 提供的少量底层操作；上层工具接口由它们组合而成。 |
| device capability | 设备能力 | `capabilities()` 的键。不要用 features。 |
| device adapter | 设备适配器 | Device 在某个部署形态下的实现（本机进程内、HTTP 远端）。设备是概念，适配器是它的实现。 |
| resource locator | 资源定位符 | 声明资源位置的 URI。 |
| endpoint | endpoint | 不翻译。引擎分配、宿主保存复用的反向 WS 稳定地址。 |
| sandbox | 沙箱 | 设备为命令进程施加的操作系统限制。 |
| sandbox escape | 脱箱 | 命令类工具显式申请不带路径沙箱执行。不要译作 escape、越权。 |
| bare run | 裸跑 | 不带路径沙箱策略执行的那一种形态（见 wording.md「无沙箱策略」）。动词 run bare，名词 a bare run；不译 unsandboxed、no-sandbox execution。 |
| tool | 工具 | — |
| core tool | 核心工具 | 引擎内置的八个常规工具。 |
| orchestration tool | 编排工具 | 引擎自己提供的七个子代理相关工具。 |
| tool source | 工具源 | 工具的来源声明。 |
| tool manifest | 工具清单 | — |
| permission | 权限 | — |
| adjudication | 裁决 | 派发工具前的判定加处置。不要译作 authorize、permission check。 |
| decision | 判定 | 权限裁决语境：只看这次调用本身得出的结论（可信 / 拒绝 / 点名要问 / 拿不准）。设计决策语境的“裁决”是另一种 decision（已定的设计决定），译 decision。 |
| disposition | 处置 | 判定之后决定怎么办的那一段。 |
| presence | 在不在 | `attended` 在场 / `unattended` 不在场。 |
| attitude | 态度 | `cautious` 谨慎 / `proceed` 放手 / `ai_review` AI 审。 |
| bounded | 有边界 | 权限里写范围不是全盘，或写了任何 `deny`。 |
| red line | 红线 | 敏感路径的写入，只有人能放行。 |
| sensitive path | 敏感路径 | 凭据文件、凭据目录与系统目录；写它是红线，读它不是。 |
| effective permissions | 有效权限 | 展开预设、合并显式配置并受父权限上限约束后的结构。 |
| permission preset reference | 权限预设引用 | `permission.preset`。 |
| permission display name | 权限显示名 | `permission.name`；只透传回显，不参与权限计算。 |
| parent ceiling | 父权限上限 | 子代理不能放宽父代理的有效权限。 |
| hook | 钩子 | 配置 `hooks` 里按时机分组的产品端点。 |
| AI reviewer | AI 审查员 | 态度为 `ai_review` 时处置拿不准与点名要问的独立模型调用。 |
| product tool | 产品工具 | 配置里声明一个 MCP 服务器、由服务器自报清单的工具。 |

## 规范与证据 / Specification and evidence

| English | 中文 | 说明 / Notes |
|---|---|---|
| spec | 规范 | 约束的唯一原文。 |
| constraint id | 约束编号 | 形如 `L-09`，永不复用。 |
| constraint registry | 约束登记表 | `contracts/invariants.json`。 |
| machine contract | 机器契约 | `contracts/` 下供程序校验的 JSON。 |
| scenario | 场景 | 一段证明若干约束的故事：前提、经过、应该看到。 |
| edge scenario | 异常场景 | 规范“异常和边界场景”表的一行。 |
| evidence | 证据 | 声明证明哪条约束、能在当前代码上给出结果的东西。 |
| closed | 闭环 | 每种要求的检查方式都有可用证据且全部通过。 |
| missing evidence | 缺证据 | 要求的某种检查方式一项可用证据都没有。 |
| semantic material | 语义材料 | `semantic/` 下的规范、登记表、场景、问题、用词表和扩展检查。 |
| semantic map | 语义地图 | 每条约束的落实状态（现算）加上问题登记（存储）。 |
| owner module | 归属模块 | 约束登记表里的 `owner`。 |
| extension check | 扩展检查 | `semantic/checks/` 下项目专属的一致性检查模块。 |
| gate | 门禁 | 合并前必须通过的自动检查。 |
| issue | 问题 | `semantic/issues/` 里登记的一条。 |
| pending decision | 待裁决 | 没定的事只登记为问题，规范不保留待裁决清单。 |
| wording table | 用词对齐表 | `semantic/wording.md`。 |

## 部署与存储 / Deployment and storage

| English | 中文 | 说明 / Notes |
|---|---|---|
| deployment mode | 部署形态 | `single` 本机、`cluster` 云端。 |
| assembly layer | 装配层 | 按部署形态绑定组件的那一层。 |
| store | Store | 不翻译。会话准入、流水和租约的共用契约。 |
| provider | Provider | 不翻译。具体数据库的事务、锁、时钟和 SQL 实现。 |
| port | 端口 | 可替换的外部实现接口。不要译作 driver、gateway。 |
| message bus | 消息总线 | 用于唤醒、停止和投递提示。 |
| interface layer | 接口层 | 引擎三层之一：对外 HTTP。 |
| orchestration layer | 编排层 | 引擎三层之一：推进代理。 |
| facts layer | 事实层 | 引擎三层之一：存事实与保证一致。 |
| kernel | 内核 | 只做“一步步调模型、调工具”，不碰数据库。 |
| ecosystem layer | 生态层 | 引擎之外、只依赖服务接口契约的 SDK 与前端能力。 |
| public read surface | 公开读面 | 历史、补档和 SSE 共用的类型化白名单出口。 |
| continuation payload | 续接载荷 | Provider 私有的后续请求数据；只在持有执行权的进程内存里。 |
| schema version | 结构版本 | 数据库结构的版本，与流水格式版本无关。 |

## 不翻译的代码值 / Code values that are never translated

`RESULT_UNKNOWN`、`anywhere-engine`、`anywhere-device`、`DeviceExecutor`、`DeviceAdapter`、`EventPipe`、`WaitMailbox`、`DispatchSubagent`、`SendSubagentMessage`、`SendParentMessage`、`StopSubagent`、`ListSubagents`、`SubagentStatus`、`Read`、`Write`、`Edit`、`List`、`Glob`、`Grep`、`Bash`、`CopyFile`、`ShellTaskList`、`ShellTaskKill`、`ChangeDirectory`、`SwitchWorkspace`、`run.started`、`step.started`、`session.forked`、`tool.ended`、`view_agent`、`view_context`、`view_timeline`、`delivery_outbox`、`archive_block`、`attended`、`unattended`、`cautious`、`proceed`、`ai_review`、`expired_only`、`local_exclusive_reclaim`，以及全部约束编号（形如 `R-01`、`PM-25`、`DV-41`）。

## 旧产品专名 / Retired product names

旧产品体系有一批专名，不是 Anywhere 术语，公开文档中不得出现，公开仓库也不列出这些名字本身。遇到旧材料里的这类词，改用下面的通用词；它们只用于解释常规的产品架构与接入方式。其中“常规配置面 / 常规运行面”已收在[核心术语](#核心术语--core-terms)里，此处不重复。

| English | 中文 | 说明 / Notes |
|---|---|---|
| product / example product | 产品 / 示例产品 | 指被接入的调用方产品。 |
| conventional integration | 常规接入方式 | — |
| conventional tool set | 常规工具集 | — |

Old product-system proper names are not Anywhere terms and MUST NOT appear in public documentation; the public repository does not list the names themselves either. When you meet one in older material, use one of the generic terms above. They are only for describing the conventional product architecture and integration. The two plane terms are listed once, under Core terms above.

## 术语表 / Glossary

- **术语表**：记录全库每个概念唯一中英译法的表。
- **配对**：一篇文档的英文版、中文版和一致性记录三件套。
- **契约值**：由 schema 或机器契约固定拼写的数据值，任何语言下都不翻译。
