# 视图

[English](views.md) | 中文

本章属于[地基规范](./README.zh.md)。约束写法与编号规则见规范总览。

<a id="views-1"></a>

## 视图

<a id="four-tables-eight-views"></a>

### 四张表、八个视图

| 表 | 视图 | 内容 | 主要读者 |
|---|---|---|---|
| `view_context` | 模型上下文 | 下次给模型看什么；每条消息一个条目 | Runtime 备料 |
| `view_timeline` | 消息时间线 | 界面显示哪些卡片；每张卡一个条目 | 界面 |
| `view_agent` | 配置 | 当前生效配置所在的 `input.received` 序号 | Runtime |
| | 执行状态 | 执行到了哪一步、是否挂起；最后一次执行的结局、开始时间、结束时间和结果预览（V-05） | 上层、会话列表（读主代理）、子代理面板 |
| | 未结束调用 | 已有 `tool.dispatched`、还没有 `tool.ended` 的调用 | 接手的节点 |
| | 未决阻塞 | 已开始、还没结束的审批和等待 | 上层、界面 |
| | 设备状态 | 这个代理的当前活跃空间及各空间工作目录：消息配置读入与 `session.created`、`tool.ended` 的空间声明共同折叠；配置与工具共享当前活跃空间，保留每空间 cwd（执行设备环境规范 DV-08） | Runtime 调用工具、权限判定 |
| `view_tool_state` | 工具状态 | 每个工具源与同步钩子的最新状态（TS-09、HK-15）；每代理一行 | Runtime 调用工具、同步钩子回调投影 |

- **V-01** 视图不得存任何流水里没有的东西（收件箱因此不是视图，见“收件箱”一节）；每个视图字段必须能在流水里找到来源。
- **V-02** 视图只由折叠函数从流水算出；折叠函数是纯函数，同一行折几遍结果都相同。
- **V-03** 每张视图都必须满足：提交时的增量结果 ≡ 重算的结果。重算 = 清空这个代理在这张视图表里的全部内容（有序条目，或每代理一行的那一行，连同“已折叠到第 N 行”的进度），流水一行不动，再从流水第 1 行起逐行折叠（跳过死区）。地基为每张视图自动提供这条测试。
- **V-04** 结构变更按 DB-04 离线升级，不兼容基线前的开发库；读路径不得兼容旧格式。
- **V-05** 每个代理的执行状态都带“最后一次执行”：执行标题（IB-11）、结局、开始时间（`run.started` 的发生时间）、结束时间（`run.ended` 的发生时间）和结果预览（这次执行里最后一条助手消息正文的前 200 个字符）。耗时由读方用结束时间减开始时间；正在跑的执行用开始时间现算。

<a id="agent-directory"></a>

### 代理目录

`view_agent` 同时记录代理创建阶段和主子关系（SA-02、SA-06）。`creation_state` 为 `dispatched` 或 `created`；`parent_agent_id`、`parent_call_id`、`definition_name`、`agent_name` 来自明确的派遣/创建声明，`task_title` 来自派遣任务。主代理无父身份；派遣清单不是主代理行上的数组。

`(session_id, parent_agent_id, agent_id)` 索引支持直接关联查询。provisional 行不表示创建事实已经提交，不改变 idle/running 执行语义。只读目录查询不建行、不访问流水和时间线。内部重建可读取流水，但对 fork 导入边界内的派遣不建立关系；重建父代理只重算其 provisional 关系，不清理已创建子代理自己的状态。

`view_agent.inherited_subagents` 是另一种独立事实：F-07 的静态历史引用 JSON 数组，默认 `[]`，不是派遣目录或运行状态。它只从本会话创建分叉的 `session.forked.inherited_subagents` 折叠；重建从完整创建事实恢复，回退隐藏标记不清除。普通读取复用代理行，普通执行状态更新不重写清单，不访问来源会话或流水。

三库在 `view_agent` 维护轻量终答坐标列 `view_agent.answer_seq`（可空整数），指向本 Run 已提交终答卡在 `view_timeline` 中的流水序号 `seq`（匹配 SA-04 选答规则：取当前执行最后一条完成且无工具调用的模型回答；空的合格回答覆盖较早候选并更新或清空该坐标，不回退到更早非空回答；新执行开始、失败或中断时清空）。公开子代理目录的 `result_preview`（CF-30、服务接口规范 SV-10）在同一授权快照内按该子代理、当前 Run 与该坐标索引点读 `view_timeline` 中已按产出步配置脱敏的终答卡正文，再取前 400 字符作为目录摘要（先遮，再取前 400 字符——这是目录摘要字段，不是卡片正文），不在 `view_agent` 持久保存第二份公开文本，也不得回退暴露私有 `view_agent.subagent_result`（SA-04 私有结果投递原文）。增量提交与历史重建（回退、分叉、归档恢复）按同一 SA-04 选答与按步 CF-30 投影规则维护该坐标与终答卡（V-03、V-26）。三库在各自 `schema.sql` 中声明本列并在启动布局核验中强校验，拒绝旧布局而非在线迁移或改写既有数据库（V-04）。

审批开始时即从完整动作快照更新工具名称、标题和生效参数，合并到同一 `tool:{call_id}` 卡与当前工具摘要。公开 `approval_request` 不含内部 `action`、路径解析和设备目录事实。派发、结束及重建后的公开工具卡也不得携带 `resolved_file`、`resolved_paths`、`device_directories` 或 `bash_execution`。目录与运行事实保存在 `approval.started.action.device_directories`，供审批恢复使用。派发行保存文件工具的真实路径 `resolved_file` 与 `resolved_paths`，直接派发 `Bash` 时保存 `bash_execution`。未决审批的展示信息直接来自批准动作的安全投影，不依赖已有派发行。

用户消息时间保留首次入箱时写入的消息 timestamp；历史有效时间原样保留，缺失或 0 保持未知，禁止改用消费时间。其他消息时间由流水发生时间在同一折叠规则中补入上下文；可靠的继承原时间保持。提交口回执只交回本次实际写入的投影消息，Runtime和模型/工具插口使用回执而非原始消息进入内核，保证同进程下一次请求与重建一致。Runtime 随派发行记录工具派发时间，终局清理前计算 duration_ms；原流水正文不被时间装饰改写（M-10、V-03、V-18）。

<a id="accepted-call-source"></a>

### 已受理调用来源

`creation_principal` 保存 `session.created.source_principal` 的不可变创建归属；分叉末尾的 `session.forked.source_principal` 明确声明新创建者并覆盖复制前缀的归属。`source_principal` 是本代理最后已读的执行来源：创建时取同一声明，之后只由 `input.received(kind=user_message)` 更新；子消息与结果只保存其生产方来源，不改接收者执行来源。两列是规范排序 JSON，内容恰好是 `product_id`、`product_auth_version`、`product_key_version`，与用户身份、JWT、设备凭据、配置及业务 origin 分开保存。

恢复开放步只读已生效来源，排队用户消息不能提前改变它；新来源读入后，即使配置正文相同也需要重绑定设备授权。缺少已受理产品来源的历史事实按产品身份与认证规则处置。普通 key 轮换保留已受理来源，后续派发按 DI-04 校验产品仍存在，以及原认证代际仍然有效。两列同样由折叠重建、回退与归档恢复，不反向写事实、不向模型消息或普通输入卡公开。创建归属属于导入来源事实，回退跨过创建行或分叉标记也不撤销；重建从完整流水恢复本会话最新创建/分叉声明，执行来源只再应用该声明之后的活用户输入，复制前缀的旧输入不能覆盖新会话来源。

<a id="entry-coordinates"></a>

### 条目坐标

只有 `view_context` 和 `view_timeline` 是有序条目；`view_agent` 和 `view_tool_state` 是每代理一行的状态，只记“截至第 N 行”的结果。

- **V-10** 每个有序条目的坐标是 `(行号, 行内序号)`：行号 = 生成它的那一行流水，行内序号从 0 起，按内容里的先后依次分配。
- **V-11** 条目字段：行号、行内序号、条目键、最后更新行号、状态、内容。主键 `(会话, 代理, 行号, 行内序号)`；`(会话, 代理, 条目键)` 唯一。模型上下文的活跃条目保存完整消息，已折叠条目的 `message` 为 SQL NULL，状态仍明确记为 `folded`；折叠与清正文在同一条更新中完成，重复投影不得重新填回已折叠正文。正常备料、压缩输入、导出与用量统计仍只读活跃正文，不回读流水。仍可续做的执行需要已折叠的终态消息时，提交方在续做所需的已提交视图中保留完整消息，包括同一投影规则生成的原始时间、提醒和工具耗时。接手从一致快照依 V-26 读取，耗时取自同一调用已提交的派发与结束事实。时间线条目继续保存展示内容。
- **V-12** 一行流水生成的条目数不设上限；`input.received` 的消息列表有多少条、`session.created` 的继承背景有多少条消息，都只写一行，不分段。
- **V-13** 后面的行按条目键原地更新已有条目：坐标不变，记下最后更新行号；读方按最后更新行号判断条目新旧。时间线条目的更新是**合并**：后一行带来的字段并进已有内容，同名字段取后一行的值，之前带来的其余字段保留；条目的类别取最后一行的。合并只看最外一层字段，不深入合并字段内部。模型上下文的条目键带行号、一行只产生自己的条目，同一键的再次写入是整段替换。时间线上一次工具调用只有一张工具卡，入参、审批、等待与结果都在这张卡上：审批与等待不另生成卡片，按调用编号并进工具卡，请求与结果各占一个字段（`approval_request` / `approval_result`、`wait_request` / `wait_result`），不与工具结果的同名字段互相覆盖。工具卡带 `title`（工具的标题，TL-04）：模型提议先生成同一调用卡，审批开始时从完整动作快照带上标题、生效参数和审批请求，派发时从获准动作取得标题；产品界面显示工具时读它，空串时产品自己决定显示什么。`tool.ended` 并进工具卡时，提交方校验结束事实的类型、归属和调用身份，并随同一次事务写入调用编号 `call_id`、结局 `outcome`、该结束行的行号 `result_seq` 、被取代的实时条目 `replaces` 和已声明的公开结果字段；已带 `result_seq` 的工具卡再收到不同的 `result_seq` 时存储拒绝写入，所在提交整体不生效（每个调用至多一行结束行，T-14）。历史、docs SSE、开屏文档和子代理观察从同一授权快照读取完整的已提交卡片投影。公开卡片投影对卡片的正文、参数、摘要与原因不设长度上限：文本字段提交时多长就发布多长，不加省略号。一个字段能有多长只由流水里已提交的事实决定——工具结果是 TL-19 卸载全文后保留的预览，用户消息不限长度（SK-10）；长卡片的存储占用由会话归档承担，不靠截短读者看到的内容。工具消息保留 TL-19 的卸载预览、附件与全文引用。内部来源坐标及 `resolved_paths`、`resolved_file` 仅供内部使用。投影缺失、摘要不符或归属损坏时，整次读取报告存储损坏。
- **V-14** 条目排序必须是 `ORDER BY 行号, 行内序号`。
- **V-15** 每个代理的折叠水位“已折叠到第 N 行”记在 `view_agent` 的这个代理一行上，与四张视图的条目在同一事务里更新、只增不减，作为对外水位（MB-05）。折叠与提交同一事务，读方不会读到折了一半的视图，所以读条目不按水位过滤；同时返回水位与条目的读取必须在同一快照里完成，否则水位可能比条目新。
- **V-16** 时间线翻页以执行为单位（V-21）：游标是执行卡的坐标 `(行号, 行内序号)`，向前翻读坐标更早的执行卡与它们的条目；对外编码成什么格式由接入层决定，不进地基。
- **V-17** 模型上下文的读取顺序是“摘要条目在前，其余按条目坐标”：摘要条目由压缩结束那一行生成，它的坐标必然晚于它折叠掉的那些条目，照坐标直读会得到“旧原文、再一段覆盖更早内容的摘要”，顺序正好反了。读取与压缩时切分上下文都按这个顺序，两处不得读出两种顺序。模型备料另在摘要后投影当前代理自己的留档目录（CP-20）。
- **V-18** 本步内存上下文可以纳入待随行缓冲里的 `model.call` 与 `tool.ended`，内核在落库前即可使用（C-05、R-06）。持久上下文 `view_context` 与 `context_used` 只在该次提交确认后更新。Runtime 用 `facts.fold.context_entries` 投影已经提交的行——读入行、注入行，以及压缩后的整份替换。未确认落库的缓冲不得写入 `view_context`。系统位（系统提示词，按生效配置、代理角色与代理身份现拼）是登记过的例外（Q-0026 裁决：不落库，`context_for` 按生效配置现拼——子代理与技能状态不入系统位，模型经 `ListSubagents` / `Skill` 工具按需读，SA-12、SW-02；末尾的代理身份章由读取目标声明，CF-22）。
- **V-19** 代理状态视图记录当前步号：`view_agent.step`，整数、缺省 0。折叠规则：`run.started` 归 0；`step.started` 设为该行的步号（C-10）。重算从行上的 `step` 列取值，与增量结果一致（V-03）。该列不进对外响应（接口层白名单取值）。代理状态视图另记 `tool_sources`（JSON 文本，按源名索引的工具源记录）：`run.started` 清空；`tools.resolved` 按源名合并进它。工具状态视图（`view_tool_state`）每个键另记 `updated_run`、`updated_step`：照抄写这个键的那一行的执行编号与步号。键的命名空间：Anywhere MCP 协议的工具状态用 `anywhere-mcp:{工具全名}`，同步钩子的跨轮状态用 `hook:{处理者编号}`（HK-15），其余为工具源声明键。`hook.applied` 携带 `state` 时按该行的 `hook_id` 换算成 `hook:{hook_id}` 键整体替换或清除。代理状态视图另记 `stage`（JSON 文本，当前阶段），只由开始行单独落库的工具调用得出：`tool.dispatched` 设为 `{kind: tool, call_ids}` 并把调用编号追加进 `call_ids`（原来不是 `tool` 就从空列表起）；`tool.ended` 从 `call_ids` 里去掉它，去空了置空；`run.started`、`run.ended` 置空。请求模型、退避等待与压缩上下文进行中都不在流水里（T-10、C-05），不进 `stage`。代理状态视图另记 `config`（JSON 文本，还原后的完整配置正文，CF-21 折叠物化；`agent_config` 只读它）——这一列同样不进对外响应、`last_call`（JSON 文本，最后一次成功模型调用的 `{usage, timing}`）与 `context_used`（整数，模型给出的上下文大小）：`outcome` 为 `completed` 的 `model.call` 写入它的 `usage` 与 `timing`，并仅在 `usage.prompt_tokens` 与 `usage.completion_tokens` 都为非负整数时把 `context_used` 设为两者之和（缺失为未知，真实零合法）；残缺 usage 不校准旧基线，只累计新增回答估算；`outcome` 为 `completed` 的 `context.compaction` 把 `context_used` 置空、不动 `last_call`。这些新列同样不进对外响应——唯一的对外出口是事件流 `agent` 快照里按 SDK 规范 SV-09 整理过的字段（`tool_sources` 不含清单正文，`last_call` 整理成调用速度，`context_used` 成为上下文占用的 `used`）；Postgres 的 `view_agent_get` 点名列要同步加。
- **V-20** 每个代理有一个版本号 `view_agent.rev`，整数、缺省 0、只增不减。凡改动这个代理对外文档的事务——时间线条目、代理状态快照、收件箱、待答复、后台进程、子代理列表（服务接口规范 SV-03）——在同一事务里把它加一，一个事务只加一次；改动了哪份文档，就把那份文档的版本号（`view_agent` 的 `agent_rev`、`inbox_rev`、`pending_rev`、`processes_rev`）设为这次加一后的值，时间线条目则在条目上记 `rev`（`view_timeline.rev`）。直属子代理各占 `view_agent` 一行，按产品、会话和 `parent_agent_id` 关联。子代理的代理状态快照有变化时，同一事务里另给它的主代理加一次版本号，并把加一后的值写到这个子代理行的 `subagent_change_rev`。提交推送和断线补档按这个字段查询变化行，它使用主代理的观察版本。**派遣那一行同样算一次**：主代理的 `tool.dispatched` 带子代理编号时，同一事务里给主代理加一次版本号并记到新派遣的子代理行——派遣这一刻子代理清单就变了（多出一行“已派遣、尚未登记”，服务接口规范 SV-10），而子代理自己的 `session.created` 要等投递生效才写；少了这一次，产品在派遣之后收不到推送，看到的是空清单。回滚的事务连同版本号一起回滚；版本号不重复分配，不跳着用来表示别的意思。重算（回退 RW-06、取消归档 AR-08）也是一个事务：清空视图行时版本号不清，接着原值加一次，重算出的条目与快照都记这一个值；V-03 比对的是视图内容，不比版本号。归档删掉视图行时，版本号随归档块保存，取消归档从它接着加（AR-02）。版本号是数据库里的事实，用来让读方判断“我手上的是不是最新的”“我缺了哪些”：读方带着自己见过的最大版本号回来，凡版本号更大的文档与条目都是它没见过的。
- **V-21** 时间线有执行卡：`run.started` 生成一张，条目类别 `run`，条目键是执行编号；内容 `{title, trigger, started_at}`，`trigger` 照抄 `run.started` 的 `trigger`，`started_at` 是这一行的写入时间。`run.ended` 按执行编号并进同一张卡：`{outcome, ended_at, stop_reason}`——`stop_reason: {kind, text}` 是所有结局唯一的终止原因（R-05）：失败执行收起过程后连回答卡都没有，产品除了这个字段没有任何排查依据；`text` 直接展示，不按 `kind` 拼文案。时间线上属于这次执行的条目（`run_id` 相同）就是这张执行卡的过程；唤醒它的那条消息的输入卡与执行卡同一次提交写入（IB-04），按 `run.started.trigger_input_seq` 投影并点读同一执行下的输入卡 `(seq, 0)`。该坐标是内部字段。公开执行卡用该坐标生成 `trigger_entry_key`，值为唤醒输入卡的条目键。坐标缺失时省略字段。旧执行缺少坐标时取该执行第一张匹配 `trigger.request_id` 的输入卡。执行卡只是视图条目，不改流水，重算与增量结果一致（V-03）。`run.started` 同时写入 `rewind_to_seq: null`；`run.ended` 并进时，主代理把 `rewind_to_seq` 写成回退目标（RW-12），子代理保持 `null`。`run.started` 另写入 `fork_to_seq: null`；`run.ended` 并进时，主代理把 `fork_to_seq` 写成这行 `run.ended` 自己的序号，子代理保持 `null`。这两个字段分别声明撤掉本轮与保留本轮的目标（F-02），不得互相代用。
- **V-22** `model.call` 的思考卡与正文卡载荷带这一行的 `timing`（SV-09）：`text_first_ms` 是请求发出到第一个正文片段，`first_token_ms` 是到第一个片段（思考也算），两者之差就是思考时长。这是「模型何时从思考切到正文」的唯一声明点——产品不按合成时钟或片段到达次序自己算。
- **V-23** 输入行的卡片类别由消息类别定，不看别的：`kind=user_message` 出**用户消息卡**，条目类别 `input.received`，载荷是这一行的 content 去掉 `config`（用户文本在载荷的 `messages` 列表里，产品按它画输入气泡）；其余机器投递（`subagent_result`、`subagent_message`、`background_process`）出**收件箱消息卡**，条目类别 `inbox.message`，载荷只放这封信本身 `{kind, source, title, content, request_id?, origin?, metadata?}`——`kind` 是消息类别、`source` 是送达方、`title` 是标题、`content` 是正文，`request_id` 是消息身份（IB-02）、`origin` 是来源信封（D-02）、`metadata` 是产品自行解释的消息元数据（IB-12），不带 `messages` 列表、`wake` 与 `config`。两类卡均必须在载荷外层保留已声明的消息元数据，消息元数据不得进入模型上下文。两类卡都不带 `config`（V-01 之外的另一条：配置只在流水与模型上下文里有用）。`kind=system_notice` 不出卡（DC-05）。按 CF-30（脱敏按代理各管各的时间线），对子代理发向父代理的机器投递，父代理公开时间线收件箱消息卡保留信封元数据，两类投递的正文处理相同：`subagent_message`（中途汇报，SA-13）与 `subagent_result`（本轮结果，SA-04）都是子代理交给父代理的消息，不是父代理的模型输出，也不是子代理时间线上的展示面，所以卡片的 `title` 与 `content` 是这条 `input.received` 行里投递的标题与正文原样，不施加任何一方的 `model_output_redaction`；`subagent_result` 的 `title` 是父代理派遣时给的本轮任务标题。父代理模型上下文里那条 `SystemReminder` 对两类投递保持的正是同一份原文标题与正文；用户通过子代理目录 `result_preview` 与子代理详情看到的，是子代理时间线上已按 CF-30 脱敏的输出。`background_process` 的正文已在工具与后台进程边界按 CF-29 脱敏，其卡片 `content` 与上下文 `SystemReminder` 正文保持一致，不由产品从 `messages` 里再拆。
- **V-24** 已废除。
- **V-25** 产品创建主代理时可声明会话元数据 `metadata`，必须是可选标准 JSON 对象，字段与业务含义由产品定义，引擎只保存和原样回显。省略或 `null` 为未声明，空对象必须保留；非对象、非字符串对象键、非有限数值或非 JSON 嵌套值必须在创建前拒绝。它只随 `session.created` 外层保存，折叠到 `view_agent.metadata`（规范排序 JSON 文本，未声明为 `null`），是不可变创建属性，不得被消息级 `metadata`、配置或工具状态覆盖。公开代理快照、代理列表与批量状态必须返回对象或 `null`，不得回扫流水组装普通读面。创建幂等比较必须包含规范化元数据，对象键顺序无关、数组顺序有意义，布尔值与数字不得混同；内容改变按 `REQUEST_CONFLICT` 拒绝。增量折叠、重建、归档恢复与回退必须一致，回退到第 0 行也必须从完整创建事实恢复该属性，与创建归属一样不随对话撤销。分叉按既有完整前缀复制保留来源创建元数据；普通背景初始化只复制显式背景，不继承来源会话元数据；子代理没有声明时为 `null`，不隐式继承主代理元数据。会话元数据不得进入内核消息、模型上下文、背景消息数组或历史卡片，不得参与权限、调度、唤醒和来源认证。

- **V-26** 常规执行、业务查询和观察补档必须读取已提交视图、已确认的 Runtime 内存视图或各自的权威运行设施。提交方以当次事实增量更新所需投影。正常备料、审批、答复、Hook、子代理结果、后台进程和产品历史读取的调用链不得读流水，包括按行号点查补字段。读量受已请求数据、活跃状态和提交增量约束，无关历史增长不得扩大常态读取范围。流水读取限于专用 Debug、归档打包、回退、分叉和明确的重建恢复。精确重交依 C-02 在写入边界核对已提交的来源键、摘要和批次身份，通过可直接寻址的提交身份投影取得。V-13、SV-01、SV-08 和上下文读面继续遵守各自的载荷、校验及授权约束。
  主代理的活动更新必须按子代理身份交付受影响的目录项。后台进程观察必须按启动身份交付受影响的目录项。两类目录的旧记录均通过有界历史页读取。

一行流水生成多少条——这张表由注册表的 `view` 段渲染（`node semantic/checks/view-table.mjs`），一致性检查逐字比对，不手改：
<!-- view-table:begin 由 semantic/checks/view-table.mjs 从 journal-types.json 的 view 段生成，勿手改 -->
| 流水行 | 模型上下文 | 消息时间线 | 代理状态 | 工具状态 |
|---|---|---|---|---|
| `session.created` | 按 `content.messages` 逐条展开（N 条） | 0 | `workspaces`、`config`、`context_used`、`creation_state`、`parent_agent_id`、`parent_call_id`、`definition_name`、`agent_name`、`product_id`、`source_principal`、`creation_principal`、`metadata`、`dispatch_run` | — |
| `run.started` | 0 | 1 张执行卡（按执行编号） | `status`、`run_id`、`last_title`、`suspended`、`last_outcome`、`step`、`tool_sources`、`stage`、`started_at`、`finished_at`、`first_round_started_at`、`dispatch_run`、`last_reason`、`result_preview` | — |
| `input.received` | 按 `content.messages` 逐条展开（N 条） | 1 张输入卡：`kind=user_message` 为用户消息卡，机器投递为收件箱消息卡（`kind=system_notice` 时 0） | `config_seq`、`config`、`workspaces`、`context_used`、`config_request_id`、`config_occurred_at`、`source_principal`、`metadata` | 可写 |
| `input.rejected` | 0 | 1 张被拒输入卡（`input.rejected`：请求编号、输入类别、首次入箱时刻与安全错误 `INVALID_CONFIG`；不进模型上下文） | 不改 | — |
| `tools.resolved` | 0 | 有失败的 MCP 工具源时出 1 张通知卡 | `tool_sources`、`context_used` | — |
| `step.started` | 0 | 0 | `step` | — |
| `model.call` | 1 条消息（`content.message`） | 思考、正文、每个工具调用各 1 张，坐标按这个顺序排（模型先思考后作答） | `last_call`、`context_used`、`tool_calls`、`result_preview` | — |
| `hook.applied` | 0 | 并进对应工具卡，不新开卡 | 不改 | 可写 |
| `approval.started` | 0 | 并进对应工具卡，不新开卡 | `status`、`suspended`、`blocks`、`tool_calls` | — |
| `approval.ended` | 0 | 并进对应工具卡，不新开卡 | `blocks` | — |
| `tool.dispatched` | 0 | 1 张工具卡（按调用编号） | `stage`、`tool_calls` | — |
| `wait.started` | 0 | 并进对应工具卡，不新开卡 | `status`、`suspended`、`blocks` | — |
| `wait.ended` | 0 | 并进对应工具卡，不新开卡 | `blocks` | — |
| `tool.ended` | 1 条消息（`content.message`） | 1 张工具卡（按调用编号） | `workspaces`、`stage`、`config`、`context_used`、`tool_calls` | 可写 |
| `step.ended` | 0 | 0 | 不改 | — |
| `context.compaction` | 1 条摘要 + 1 条压缩点提醒（压缩成功时） | 1 张压缩卡 | `context_used` | — |
| `run.ended` | 1 条消息（`content.message`） | 并进这次执行的执行卡，不新开卡 | `status`、`last_outcome`、`suspended`、`stage`、`context_used`、`finished_at`、`first_round_finished_at`、`dispatch_run`、`last_reason`、`last_completed` | — |
| `session.forked` | 1 条消息（`content.message`） | 1 张分叉分割线（可跳转来源位置） | `inherited_subagents` | — |
| `session.rewound` | 0 | 0 | 不改 | — |
| `session.archived` | 0 | 0 | 不改 | — |
| `session.restored` | 0 | 0 | 不改 | — |
<!-- view-table:end -->

表格是**类型级的能力声明**：说这一类的行最多能派生什么。是否真的派生由行内容决定——`session.created`、`tool.ended` 只在带 `workspaces` 时改空间状态并同步有效配置 active，声明有效配置变化的 `input.received` 更新配置与活跃空间并写 `config_seq`，公开输入的等值配置沿用原位置，`context.compaction` 只在 `outcome=completed` 且有切点时留下摘要与压缩点提醒（CP-04、CP-18），`run.ended` 只在失败、被停止或预算到顶时带执行结束提醒（R-12）。类型级声明表达不了的两条例外在这里写明：

- **CP-11**：`input.received` 的 `into_model_input` 为否时，照常进流水与时间线，但不进模型上下文（条目数 0）。
- **CP-04/CP-07**：压缩成功后，切点之前的条目标成被折叠、更早的摘要条目一并折叠；摘要条目在读取时排在最前（V-17）。

## 异常和边界场景

| 场景 | 结果 | 约束 |
|---|---|---|
| 创建会话元数据在恢复与回退后保持且不受消息元数据覆盖 | View Agent 原样回显；增量和重建一致，回退到0保留；不进入模型，非法创建拒绝 | V-25、V-03 |
| 已折叠上下文条目再次投影或接管恢复 | 重复投影不填回正文；接手从续做所需的已提交视图获得完整消息，活跃读取与正常接手续做的流水读取数为零，增量与重建一致 | V-11、V-03 |
| 长会话继续执行并观察最近变化 | 常规调用链的流水读取数为零。读量受请求范围和实际变化约束。子代理及后台进程单项结案分别交付对应目录项的变化 | V-26 |
| 从有效历史重建后继续会话 | 重建结果等于同一有效历史的提交投影，恢复后的常规调用再次从视图读取 | V-26、V-03 |
| 超长用户消息、超长工具参数或大体积压缩摘要提交 | 时间线上对应的卡片完整发布，正文、参数、摘要与原因不加省略号；工具结果仍是 TL-19 卸载全文后的预览；重建后的卡片与原提交逐字节相同 | V-13、TL-19 |

<a id="key-trade-offs"></a>

## 关键取舍

- **两列坐标代替固定槽位**：选了条目坐标用 `(行号, 行内序号)` 两列，保留排序、幂等和截断的全部性质，没有条数上限。否掉：给每行流水预留固定数量的槽位——单行条目数受限，长背景被迫分段。
- **卡片提交时多长就发布多长**：选了公开卡片投影不裁任何文本字段，读者看到的就是完整事实，不会拿到半截正文却不知道其余在哪；长卡片的存储占用由会话归档承担。否掉：投影时把卡片里每个字符串裁到固定字节上限——用户消息或工具参数被裁掉却没有任何标记说明，使用者分不清是显示被裁还是模型上下文真的被裁，省下的只有磁盘，而磁盘归档本来就会回收。
- **摘要在读的时候提到最前**：摘要条目由压缩结束那一行生成，坐标必然落在它折叠掉的条目之后；而模型上下文要的是“摘要 + 切点之后原文”（CP-04）。选了在读取时按 V-17 排，而没有给摘要另造一个坐标——坐标只能落在某一行上，硬塞一个“在切点之前”的坐标会和那一行已有的条目撞主键，等于用假坐标换真顺序。否掉：把摘要塞进切点那一行的坐标。

<a id="glossary"></a>

## 术语表

<a id="terms-coined-here"></a>

### 自造术语

| 术语 | 定义 | 用途 |
|---|---|---|
| 会话元数据 | 产品创建主代理时声明的自由 JSON 对象 `metadata`，只随创建事实保存，投影到 View Agent，与消息元数据独立 | 产品附加业务信息的保存与回显 |
| 视图 | 从流水折叠出来的表 | 读取与恢复 |
| 条目键 | 一条有序条目的稳定标识 | 后面的行按它原地更新同一条条目（V-13） |
| 折叠水位 | “已折叠到第 N 行”，记在 `view_agent` | 对外水位：客户端据此判断缓存是否过时（V-15） |
| 折叠 | 按行读流水、更新视图的纯函数 | 增量更新与重算 |
| 条目坐标 | `(行号, 行内序号)` | 有序视图条目的排序与回退截断 |
| 结果预览 | 最后一次执行里最后一条助手消息正文的前 200 个字符 | 会话列表、子代理面板显示 |

<a id="industry-terms"></a>

### 行业术语

| 术语 | 定义 | 在本篇的用途 |
|---|---|---|
| 快照读 | 在同一时间点的数据状态上完成多次读取 | 视图读一致 |
| 游标 | 分页时标记“读到哪里”的位置值 | 时间线翻页 |
