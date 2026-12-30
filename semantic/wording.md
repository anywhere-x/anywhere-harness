# 用词对齐表

全库用词的权威。规则见 `develop-harness` 技能的用词说明。拆分或统一一个词时在这里加一行。

| 用这个 | 意思 | 不要再用 |
|---|---|---|
| 有效增量超时 | 等待首次或下一次实际正文、思考、工具调用增量的最长连续时长；由 `model.output_idle_timeout_s` 单独配置，缺省 180 秒 | 无输出时把心跳或用量统计当成进展 |
| 配置形状 | 请求配置的字段集合、类型与固定结构；不包含运行中的资源事实，SDK 与引擎共用同一机器契约检查（SK-14） | 用结构检查代替配置已受理或资源可用证明 |
| 部署同构 | 本地与云端共用执行核心，基础设施组件遵守统一行为契约；恢复策略由安全边界显式声明，核心只消费声明 | 只用端口签名相同表示行为一致、按后端或 single 字样猜测快速恢复授权 |
| 恢复策略 | 启动边界或可信宿主显式声明的恢复授权。安全默认 `expired_only`，承担本地存储域独占保证后才可授权 `local_exclusive_reclaim` | 按部署模式、后端、节点编号猜测恢复授权 |
| 部署 guard | 本地 SQLite `single` 启动时取得的固定独占文件锁，按规范化 SQLite 文件路径保护存储域 | 集群模式锁、用部署 guard 代替代理租约 |
| 预编译缓存 | 每条数据库连接保留的已编译语句，条数由 `components.store.config.statement_cache_size` 限定 | 语句缓存、statement cache 等混用说法 |
| 规范 schema | 部署选定的 PostgreSQL schema，省略或空字符串统一为 `public`。业务 Store 与 readiness 固定 `search_path` 指向同一存储域 | 由角色或 DSN options 隐式选择业务 schema |
| 执行核心 | 内核、Runtime，以及代理推进、提交、投递、阻塞和巡检的决策路径 | 用整个进程包含的装配、运维和设备连接代码代指执行规则 |
| 引擎进程 | 单个节点上承载 HTTP、巡检和代理推进的 Rust 进程。代理由进程内调度任务推进 | 用主代理指代进程角色、独立 Agent Run Worker |
| 启动恢复屏障 | 授权 `local_exclusive_reclaim` 的本机引擎完整撤销旧租约后，调度任务才开启普通巡检和领取。`cluster` 使用 `expired_only`，走普通巡检 | 等待全部模型工具完成才就绪、只凭 single 字样提前收回有效租约 |
| 本机私有通道 | 引擎或产品 SDK 与各自启动的本机设备子进程之间用于传输 Device 请求与回执的 stdio 管道 | 旧执行进程代理、公开设备 HTTP 服务、执行事实或权限的权威 |
| 过程事件 | 内核交给 Runtime 的步开始和步结束 | 用"步边界"指这件事 |
| 步边界 | 执行开始与两步之间的时刻 | — |
| 停止发起者 | 决定停止的一方：产品用户停止主代理或子代理为 `user`，主代理工具停止子代理为 `parent` | 停止方 |
| 停止节点 | 实际执行停止的节点：收到停止请求、或执行停止子代理投递的节点 | 停止方 |
| 执行标题 | `run.started` 记的这次执行的标题 | 会话标题（会话标题是产品层概念，引擎没有） |
| 分叉分割线 | `session.forked` 的时间线条目；记来源会话与复制到的行号，点击可返回来源位置，不产生模型消息 | 分叉提醒 |
| 会话 | 一个主代理加上它派出的全部子代理，共用会话编号；归档、分叉的单位 | 用“会话”指单个代理的流水或执行权 |
| 代理 | 会话里的一个执行者，有自己的流水、执行权、收件箱和状态 | 子会话（子代理不是独立的会话） |
| 主代理 / 子代理 | 会话里由产品创建的那个代理 / 主代理派遣出的代理 | 父会话、根会话、父代理 |
| 代理名称 | 派遣时给这个子代理起的名字（`DispatchSubagent` 的 `name`、`session.created.agent_name`、`view_agent.agent_name`），随创建事实固定、不本地化、只用于展示 | 代理显示名、实例名、昵称 |
| 模板名 | 子代理定义的 `name`，派遣时用 `DispatchSubagent` 的 `template` 选择 | 代理定义名（作为派遣参数名时）、定义选择器 |
| 背景消息数组 | 产品读取及初始化接口共用的 background_messages；逐条保存到创建行并展开为上下文，不复制来源流水或执行状态 | 用上下文调试wire或展示条目充当可回灌背景 |
| 会话元数据 | 产品创建主代理时声明的 metadata；作为不变创建属性投影到 View Agent，与每条消息的元数据独立 | 用消息 metadata 或配置存放会话级产品数据 |
| 消息元数据 | 产品自行定义和解释的消息级 JSON 对象 metadata；引擎只保存并透传给未读收件箱和时间线，不进入模型输入或运行决策 | 用 metadata 代替机器来源信封 origin |
| 来源信封 | 机器投递生产方声明的 origin：子代理编号或进程设备、启动调用与结局，独立于消息身份及 UserMessage.origin | 从来源键或正文猜发送者 |
| 跨代理投递 | 与触发行同事务记下、之后送到同一会话里另一个代理的动作 | 跨会话投递 |
| 代理状态 | `view_agent` 里每个代理一行的状态 | 会话状态 |
| 挂起 | 执行中的一种：这一步卡在审批或等待上没结束，执行权已释放，此刻没有节点在推进；不是空闲 | 用“空闲”“已停”指挂起 |
| 可等来源 | 生效后会给本代理收件箱添内容的可能来源：投给本代理的内容消息、本代理投出去还没生效的“创建子代理”投递、执行中的子代理、后台进程表里的行；用户消息与“停止自己”的投递不算 | 等待条件、可等消息（判据见 A-07） |
| 后台进程 | 工具启动后留在设备上继续运行的进程；结局由引擎等待者判出后写通知（BP-09），引擎只登记还没有结局的 | 托管进程（只在指设备侧的进程物理记录时用） |
| 编排工具 | 规范层面的集合称呼：引擎自己提供的七个工具——派遣（`DispatchSubagent`）、续发（`SendSubagentMessage`）、停止子代理（`StopSubagent`）、查看子代理列表（`ListSubagents`）、查看子代理进展（`SubagentStatus`）、收件箱等待（`WaitMailbox`）、发消息给主代理（`SendParentMessage`）；代码里按族组织（见下面几行） | 内建工具、系统工具 |
| 核心工具 | 引擎内置的九个常规工具：`Read`、`Write`、`Edit`、`apply_patch`、`List`、`Glob`、`Grep`、`Bash`、`CopyFile`（TL-02） | 设备工具 |
| 实验性内置工具 | `ChangeDirectory`、`SwitchWorkspace`，任何代理的清单都不会装载，也没有配置启用路径（TL-05） | 可选工具 |
| 意图 | `Bash` 参数 `intent`：显示在命令卡片上、说明这条命令是干什么的短句；选填，不参与权限判定，也不作为名为 intent 的参数传给设备。命令转到后台时，说明可以取这段文字 | 命令说明、purpose；压缩请求仍称「压缩意图」，停止仍称「用户意图」 |
| 文件变更 | 工具成功把内容写入文件时，在这次 `tool.ended` 里声明的差异：路径、新建或修改、增删行数、补丁 | 按参数自己算的 diff、文件 diff |
| 前台等待预算 | `Bash` / `exec_shell` 的 `timeout_ms`：预算内退出就返回输出；声明转后台时，到点不杀进程、交给后台进程族 | 超时杀掉、立即转后台 |
| 子代理族 | 操作"子代理"这个对象的六个工具：`DispatchSubagent`、`SendSubagentMessage`、`StopSubagent`、`ListSubagents`、`SubagentStatus`、`SendParentMessage`；代码在 `tools/subagent/` | 编排工具（那是七工具的集合称呼） |
| 后台进程族 | 操作"后台进程"这个对象的两个工具：`ShellTaskList`、`ShellTaskKill`；代码在 `tools/processes/`。转到后台由 `Bash` 按前台等待预算完成，日志按落盘路径用 `Read` 读（BP-12） | 进程工具 |
| 技能 | 设备上的一个目录：`SKILL.md` 带名字与描述，可附脚本与资料；清单由产品随配置下发（SW-01） | 插件、能力包 |
| 版本路径 | 资产副本的确定性位置：`assets/skills/<名字>/<版本>/` 或 `assets/mcp/<名字>/<版本>/`；读不到就同步、同名已存在就沿用（SW-04、TL-34、DV-14） | 副本编号、随机副本目录、同步记录 |
| 设备操作令牌 | 证明调用方有权操作对应设备，不按操作划分令牌等级 | 用重连凭证代替操作令牌 |
| MCP 连接池 | 按生效参数和规定隔离范围复用连接或进程，唯一管理续期、失效与回收 | 用 run 内清单缓存指代共享连接池 |
| 有状态 MCP | 按引擎 session_id 隔离协议连接；同 session 主子代理跨 run 共享，STDIO 固定有状态 | 按 agent_id/run_id 隔离协议连接、混用 MCP 协议会话编号与引擎会话编号 |
| 空闲租约 | MCP 资源在获取和协议请求起止续期的 120 秒存活期，active 非零不得回收 | 按创建时间回收、使用方关闭即释放共享资源 |
| 资源定位符 | 声明资源位置的 URI，由系统机制声明支持的协议（DV-49、DV-50） | 连接点、设备稳定身份 |
| 设备引用 | 产品指定的 devices.list[].id，只在会话生效配置内唯一，用于解析设备定义，不参与资源复用判断 | 用设备引用冒充物理设备身份或全服务路由身份 |
| endpoint | 引擎分配、宿主保存复用的反向 WS 稳定地址，不授予操作权，不限定调用产品，不进入模型输入 | route_key、endpoint_id、设备 URL、设备凭证 |
| 连接代次 | 当前物理连接的随机 connection_id；续期、派发与关闭必须匹配该代次 | 用 node_id 或 Runtime 实例身份代替连接代次 |
| 固定设备 HTTP MCP | 通过 device 显式指定由哪个设备负责完整 HTTP MCP 协议，不随代理位置改变 | 按 URL 或 loopback 猜执行点、跟随当前工作空间 |
| 设备授权域 | 设备已核验的授权主体、有效范围和政策版本；共同隔离设备协议资源 | 仅用主体、凭证显示名或请求声明代替当前授权范围 |
| 当前设备 | 由当前代理活跃空间引用的设备声明派生；换空间可以改变设备，设备不是独立的代理位置状态（DV-08） | 通过设备名猜位置或单独修改 current_device_id |
| 活跃空间 | 当前代理正在工作的空间，workspaces.active 表示它；产品配置读入时更新，历史工具声明仍按流水重放。配置差异比较使用当前最新有效视图（CF-21、DV-08） | 仅首次生效的初始空间 |
| 适配器 | 设备在某个部署形态下的实现（本地进程内、HTTP 远端）：**设备是概念，适配器是它在那个形态下的实现**，引擎代码对外只说设备——工具拿到的、上下文里放的、清单里带的都是设备；适配器只在设备层自己的类名里出现（`DeviceAdapter`）。边界：**工具层（`tools/`）与 Runtime 的代码里不得出现 `adapter` 作为变量名或参数名**，设备层（`device/`）内部可以 | 用"适配器"指工具操作的对象、把设备表叫 `adapters`、在工具或 Runtime 里用 `adapter` 命名变量 |
| 当前工作目录 | 代理级运行时状态（每个代理一份）：相对路径按它解析。空时取空间的工作根，保留已提交流水中的历史目录（DV-08） | `cwd`、工作区（工作区是产品概念） |
| 工具全名 | “工具源名 + 工具名”拼成的唯一名字（如 `DispatchSubagent`）；引擎内置的核心工具与后台进程工具没有源名，全名就是工具名（`Read`、`ShellTaskList`） | 裸工具名（模型调用、流水、权限规则统一用全名） |
| 裁决 | 派发工具前的判定加处置，结论是允许 / 拒绝 / 需要审批 | 授权（授权留给产品侧鉴权，那是接口层之外产品自己的事） |
| 判定 | 处置之前的一段：只看这次调用本身，得出可信 / 拒绝 / 点名要问 / 拿不准 | 判断、分类 |
| 处置 | 判定之后的一段：按在不在与态度决定拿不准和点名要问怎么办 | 裁决结果 |
| 可信 | 判定结论：直接能做 | 允许、放行、安全 |
| 拒绝（判定结论） | 判定结论：这次操作不能做 | 禁止、拦截、否决 |
| 点名要问 | 判定结论：规则 `ask` 明确要人确认（PM-22 里这是唯一的来源；引擎没有内置的敏感路径清单，PM-13 已废除） | 需要审批、待确认；红线点名 |
| 拿不准 | 判定结论：没人替这次操作担保 | 未知、灰区 |
| 在不在（`presence`：`attended` / `unattended`） | 主代理开关：`attended` 在场 / `unattended` 不在场，处置时能不能问人 | 权限模式、在线状态 |
| 态度（`attitude`：`cautious` / `proceed` / `ai_review`） | 主代理开关：`cautious` 谨慎 / `proceed` 放手 / `ai_review` AI 审（智能的无人值守），决定拿不准与点名要问怎么处置 | 权限模式、安全模式、审批开关 |
| 有边界 | 权限里写范围不是全盘，或写了任何 `deny`（读取拒绝在 Windows 命令后端不算边界） | 受限、部分访问、沙箱模式 |
| 无沙箱策略 | 这次调用最终下发的策略不带路径沙箱：没有边界，或这次脱箱已获准（`apply_sandbox: false`、`outside_sandbox: false`，不带 `sandbox_paths`）。设备有没有沙箱不参与，照常执行 | 无沙箱设备、裸跑（裸跑只指不带沙箱策略这一种执行形态，不说"降级为裸跑"） |
| 有沙箱策略 | 这次调用最终下发的策略带路径沙箱：有边界且没有获准的脱箱。设备有沙箱就严格按原策略执行，没有沙箱就明确拒绝，不改成审批、不重派 | 受限沙箱模式、沙箱请求 |
| 三态 | 命令类工具按最终下发的策略恰好三种：无沙箱策略；有沙箱策略、设备没有沙箱；有沙箱策略、设备有沙箱 | "四种判定"、"有没有边界 × 有没有沙箱"的四格矩阵 |
| 权限预设 | 引擎已声明的一组完整开关、路径、规则与说明，由权限预设引用选择 | 用产品显示名冒充预设定义 |
| 权限预设引用 | `permission.preset`：查找引擎已声明预设并完整展开的引用，保留用于回显 | 用未知 preset 充当产品标签、按预设名字猜权限等级 |
| 权限显示名 | `permission.name`：产品模式标记，原样透传与回显，不参与权限计算 | 权限种类名、把 name 当预设引用 |
| 有效权限 | 展开预设、合并显式配置并受父权限上限约束后，用于判定和处置的结构 | 用预设或显示名字代替有效结构 |
| 父权限上限 | 派遣时父代理有效权限施加的限制，子候选不能放宽 | 用字段禁令代替收窄 |
| 内置工具选择 | 主体 `tools` 字段的语义：省略或 `"all"` 为角色全集，空数组不装载任何内置工具，纯正项为精确集合，纯 `!` 排除项为全集减排除（TL-37）；空值语义与 `mcps` 服务选择一致 | 工具白名单、禁用清单 |
| 服务选择 | 子代理定义 `mcps` 字段的语义：省略或 `"all"` 继承父代理生效服务，空数组一个服务都不继承，显式数组为精确服务集合；引擎侧没有按工具排除 MCP 的语法（TL-38） | MCP 白名单、MCP 禁用清单 |
| 技能继承 | 子代理定义 `skills` 字段的语义：省略或 `"all"` 继承父代理生效技能清单（按设备清单筛选），空数组没有技能，显式数组为精确清单（SW-06） | 产品预填继承清单 |
| 权限说明 | `permission.description`：给模型看的一句话 | 权限描述、系统提示 |
| 内容匹配式 | 规则 `match` 里的“匹配式名 → 字符串”，由声明它的工具判定 | 参数规则、工具参数过滤 |
| 文件编辑类 | 工具声明 `edits_files`：它改动文件内容 | 写工具（写工具包含的内容更宽） |
| 红线（已废除） | 已废除的概念（PM-13）：引擎不再有敏感路径清单，写某个路径是不是要问人只由权限规则决定（规则 `ask` 即点名要问，规则 `deny` 即拒绝，没有规则就是普通写入）。新文档不得再把它当现行机制；历史场景编号里的 `redline` 指“引擎没有红线”这件事 | 红线审批、红线级审批、强制审批、硬审批、安全审批 |
| 敏感路径 | 人认为值得保护的路径（如凭据文件）。**不是引擎概念**（PM-13 已废除）：引擎不预置清单，受不受保护由配置里的权限规则说了算；命令能碰什么由沙箱策略与系统账户权限决定，文件名或命令措辞本身从不决定任何事 | 危险文件、黑名单路径、引擎内置的敏感清单；把路径清单当作沙箱默认禁区；凭据禁区 |
| 沙箱 | 设备为命令进程施加的操作系统限制（设备能力报告里的 `sandbox` 字段），只在请求带沙箱策略时才参与：设备有沙箱就按原策略执行，没有就明确拒绝；当前工作目录不是沙箱边界 | 隔离区、容器化；"有沙箱"不等于完整隔离（Windows 写限制沙箱只是部分写限制） |
| 脱箱 | 命令类工具的显式申请（参数 `sandbox_escape_reason` 非空即申请脱箱）：有边界时判定为拿不准并进审批，设备有没有沙箱不参与审批前提；获批后这次调用不带任何路径沙箱，原会话的读写拒绝清单不再是这次的沙箱输入。宿主授权与显式规则 `deny` 照常生效 | 逃逸、越权执行；"脱箱但仍受沙箱约束"；"脱箱后凭据禁区保留" |
| 写形态 | 一次调用真的把内容写进某个路径的方式（写文件、重定向、`tee`、`sed -i`、`cp` / `mv` 的目标…） | 写操作（写操作还包括改权限、删文件） |
| 钩子 | 配置 `hooks` 里按时机分组的产品端点 | 裁决 hook、权限 hook |
| 步边界钩子（`step_boundary`） | 每个读入点之前同步调用：声明这一步要注入的内容；请求带待读消息清单与最近事件 | 注入 hook、上下文 hook |
| 压缩前钩子（`pre_compact`） | 压缩决定之后、摘要调用之前：给摘要提示词补内容 | 摘要 hook、压缩 hook |
| 结束钩子（`stop`） | 结束关里、且这次结束可被否决时：放行或否决结束 | 停止 hook、结束拦截 |
| 调用前钩子（`pre_tool`） | 判定之前同步调用：拒绝或改写参数 | 前置 hook、守卫 hook |
| 审批钩子（`approval`） | 要问人或交 AI 之前同步调用：允许 / 拒绝 / 不表态 | 审批 hook、批准回调 |
| AI 审查员 | 态度为 `ai_review` 时处置拿不准与点名要问调用的独立模型调用 | guardian、守卫、AI 审批人 |
| AI 审查不可用 | 审查失败或超时，按拒绝处理 | 审查降级、转人工、审查异常 |
| 产品工具 | 配置里声明一个 MCP 服务器、由服务器自报清单的工具：问用户问题这类产品自己的工具 | 外部工具、自定义工具 |
| 附加请求体字段 | `model.extra_body`：产品写给模型端点、引擎原样并进请求体的顶层字段 | 透传体、自定义请求体、额外参数 |
| 运行时入口 | `@anywhere-x/engine-runtime`（`startEngine` / `stopEngine`）：产品侧启动与停止引擎子进程 | runtime 嵌入、进程内引擎 |
| 就绪行 | 引擎启动完成时向 stdout 打的、含实际监听地址的那一行 | 心跳、健康检查行（那是 `/healthz`） |
| 工具标注 | MCP 标准的 `annotations`（`readOnlyHint` 等）：只说工具的性质，只读按它判 | 工具属性、能力标签 |
| 扩展协议 | 服务器在清单响应里声明的 `_meta.protocol`（现在是 `anywhere-v2`）：规定挂起、失败分类与工具状态怎么写 | 元数据字段、私有字段 |
| 答复 | 产品按调用编号结束一个未决阻塞的动作（走 `resolve`） | 回调、回复、resolve 操作 |
| 主动压缩 | 用户请求压缩：一条带压缩意图的用户消息发出的压缩 | 压缩命令、/compact 命令 |
| 压缩意图 | 用户消息上的字段：这条消息请求一次压缩 | 压缩标记、压缩标志位 |
| 接口层 | 引擎的三层之一：对外 HTTP——建会话、发消息、读视图、收通知、停止、归档；代码在 `packages/engine/crates/engine-server/src/http/`（HTTP 入口与路由）与 `sessions.rs`、`observe/` | 接入层、SDK 层 |
| 编排层 | 引擎的三层之一：推进代理——工具与权限、运行设施、执行设备环境、分叉与回退、子代理 | run 协调层、调度层 |
| 事实层 | 引擎的三层之一：存事实与保证一致——流水与提交口、视图、投递、收件箱、唤醒判断、停止与接手的收尾行 | 底基层、持久层 |
| 端口 | 可替换的外部实现接口：存储、总线、模型供应商、设备（Rust trait：`engine-store/src/store/**` 的各 `*Store` trait、`engine-server/src/message_bus/mod.rs` 的 `MessageBus`、`engine-core/src/api.rs` 的 `ModelPort` / `ToolPort` / `Hooks`）；不是层，被各层调用 | 驱动、网关 |
| 生态层 | 引擎之外、只依赖服务接口契约的 SDK 与前端能力（如 `engine-sdk`）；不是引擎的一层 | 第 5 层、SDK 层 |

## 英文用词

代码标识符、表名、端口方法名用同一个英文词。一个概念只对应一个英文词；层级不同
（表名 vs 动作名 vs 对外工具名）但指的是同一件事时，写在这里说明，不要当成第二个词。

| 中文 | 英文 | 不要用 |
|---|---|---|
| 收件箱 | `inbox`（表 `inbox`、端口 `inbox_put` / `inbox_peek` / `inbox_delete`） | `mailbox` 指概念（它只作为产品可见的工具名 `WaitMailbox` 出现） |
| 状态快照 | 统称 `snapshot`；`docs` 事件里的字段 `inbox` / `agent` / `subagents` / `processes` / `pending` | `state`、`sync` |
| 文档变化事件 | `docs`（事件流上的事件名） | `view`、`update`、`patch` |
| 版本号 | `rev`（`view_agent.rev`、各快照的 `*_rev` 列、`view_timeline.rev`、事件与快照上的字段） | `version`、`seq`（那是流水行号）、`watermark` |
| 事件管道 | `EventPipe`（端口；实现 `InMemoryPipe`、`RedisPipe`） | `channel`、`buffer`、`bus`（那是提示用的消息总线） |
| 执行卡 | 时间线条目类别 `run` | `turn`、`run_card`（那只是注册表里的视图效果名） |
| 用户消息卡 | 时间线条目类别 `input.received`（`kind=user_message` 的输入行）：用户本人说的话，载荷带 `messages` | `user_card`（那只是注册表里的视图效果名） |
| 收件箱消息卡 | 时间线条目类别 `inbox.message`（机器投递读入后的那张卡：子代理结果、子代理消息、后台进程结局）：载荷 `{kind, source, title, content}`；其中 `subagent_message` 与 `subagent_result` 在父公开面都原样发布投递的标题与正文（不施加任何一方的 `model_output_redaction`，超长正文按预览上限截断），`subagent_result` 的 `title` 是父代理派遣时给的本轮任务标题；两者均保留信封元数据 | 把机器投递画成用户气泡、`notice_card` |
| 输入卡 | 上面两种卡的统称：都来自读入一条消息，按消息类别分成用户消息卡与收件箱消息卡 | — |
| 尝试键 | `live` 里 `model_attempt` 与模型片段的 `key` | `attempt_id`、`call_id`（那是工具调用编号） |
| 实时进展 | `live`（事件流上的事件名；种类字段 `kind`，有始有终的带 `phase` / `key` / `label`） | `model_delta`、`tool_output`、`activity`、`progress`（作事件名） |
| 当前阶段 | `stage`（`agent` 快照与代理状态视图的字段；种类字段 `kind`：`tool`） | `activity`、`phase`（那是 `live` 里有始有终进展的字段） |
| 上下文占用 | `context_usage`（`agent` 快照的字段：`used` / `window` / `compact_at`） | `token_usage`、`context_ratio` |
| 调用速度 | 结束后的准确值 `last_call`（`agent` 快照与代理状态视图的字段），生成中的估算值 `stats`（`live` 片段的字段）；流水上的测量是 `model.call.timing` | `metrics`、`perf`、`speed` |
| 待答复快照 | `pending`（只能由产品经答复入口结束的审批与工具等待） | `needs_human`、`awaiting_user` |
| 收件箱读入 | `intake`（Store 端口 `RunIntakeStore` 的 `open_run` / `intake_step`，在 `engine-store/src/store/run.rs`；Runtime 侧在 `engine-runtime/src/run_state/intake.rs`） | `reader`、`consumer`、`ingest` |
| 输入行 | `input.received`（流水类型；字段 `source`、`messages`） | 读入行（旧称，指同一行）、注入背景（旧称，现并入 `session.created.messages`） |
| 步边界生产方 | 在步边界注入点产出提醒的组件（R-11）；代码在 `engine-runtime/src/execution/step_boundary.rs`（`StepBoundaryRequest` / `BoundaryConsult`），环境提醒（CF-19）在 `execution/environment.rs` | 钩子（那是 HK 系列的 HTTP 钩子）、观察者 |
| 注入点 | 引擎注入的两个槽位之一：`before_model` 末尾、写 `step.started` 之前调用步边界生产方并提交它们产出的行（R-10）；另一个槽位是读入之前的同步钩子（HK-10） | 拦截器、中间件；用"注入点"单指步边界生产方那一处 |
| 收件箱等待 | `inbox_wait`（`open_inbox_wait`、`resolve_inbox_waits`、`inbox_waits`） | `mailbox_wait`、`wait_box` |
| 后台进程 | `background_process`（表名；收件箱消息类别的枚举值同此） | `process_notice`、`daemon`、`job` |
| 子代理编号 | 流水字段 `child_agent_id`；工具参数与结果字段 `agent_id`（各自由契约规定，同一个编号） | `sub_agent_id`、`child_id` |
| 工作记录 | 子代理某次执行在公开时间线留下的任务、说明、调用及结局；详情按 `item_id` 展开 | 将私有思考或原始流水称为工作记录 |
| 派遣调用编号 | `parent_call_id`：派遣这个子代理的那次工具调用编号（子代理快照与子代理 `session.created` 上都有）；产品按它对回派遣卡 | `call_id`（那是工具调用编号本身）、`parent_id` |
| 执行 | `run`（`run_id`、`run.started`） | `task`、`execution`（`exec` 留给设备原语） |
| 执行进程（已退役） | 旧称 `Agent Run Worker` 与它的部署数量字段 `server.execution_workers` 都已退役（EW-01）：每个节点只有一个 Rust 引擎进程，由 Tokio 在进程内调度；配置里再写 `server.execution_workers` 启动即被拒绝。现行描述用“引擎进程” | 用设备 `background_process` 指代引擎执行进程；把 `Agent Run Worker` 或 `server.execution_workers` 当现行配置 |
| 步 | `step`（`step.started`） | `turn`、`round` |
| 流水 | `journal` | `log`、`stream`、`history` |
| 裁决 | `adjudicate`；结论 `Decision` | `authorize`、`permission_check` |
| 在不在 | `presence`；取值 `attended` / `unattended` | `permission_mode` |
| 态度 | `attitude`；取值 `cautious` / `proceed` / `ai_review` | `permission_mode`、`safety_mode`、`mode` 单用 |
| 内容匹配式 | 规则字段 `match`；工具侧入口 `match_rule` | `params`、`filters` |
| 挂起 | `suspended`；被挂起的那件事 `block` | `waiting` 当状态用、用 `idle` 指挂起 |
| 租约 | `lease` | `lock` |
| 回退 | `rewind` | `rollback`、`undo` |
| 归档 | `archive` | `pack`、`snapshot` |
| 撤回 | `withdraw` | `revoke`、`recall` |
| 投递 | `delivery`（跨代理投递 `cross_agent_delivery`） | `relay`、`forward` |
| 设备 | `device`；部署有哪些设备是 `devices`（设备编号 → 设备，`ToolRegistry.devices` 与 `ToolContext.extras["devices"]`）；设备原语 `primitive` | 用 `node` 指设备（节点是引擎侧概念）、用 `adapter` 指设备 |
| 设备能力 | `capabilities()` 的键（`request_dedupe` 等） | `features`（旧名，已不用） |
| 意图 | `intent`（仅 `Bash` 参数） | `purpose`、`summary` |
| 文件变更 | `file_change` | `diff`、`file_diff` |
| 附加请求体字段 | `extra_body` | `extra_params`、`custom_body`、`passthrough` |

| 响应头转发 | response_header_forwarding，产品声明来源到目标的映射，引擎使用最新有效值 | 按供应商猜测的动态头 |
| 传输记录 | model.call中只包含声明响应头的封存记录与恢复范围 | 全量响应头日志 |
| 续接载荷 | 正式 continuation 字段承载的 Provider 私有后续请求数据；属于执行期临时数据，只保存在持有执行权的进程内存中，执行结束或释放执行权即丢弃，不随消息持久化 | 在 metadata 里塞协议字段、封存落库后跨执行恢复 |
| 模型输出脱敏 | `model_output_redaction` 清单与 `$secret` 值合并后，仅在面向普通用户的展示面（时间线公开投影、`live` 实时预览与子代理目录 `result_preview`）按步先遮、再整段发布（不裁长度）并替换为 `[redacted]`，不落流水镜像且历史重建等价（CF-30）；开发者上下文两接口不应用 CF-30，工具返回脱敏（CF-29）不读取清单 | 把清单用于工具结果或开发者上下文两接口、改写实际执行参数、在流水写公开镜像 |

## 术语表

- **用词对齐表**：记录全库每个易混概念唯一用词的表。

压缩留档：被摘要替换的上下文条目在设备上的 Markdown 文件；设备编号与绝对路径随成功压缩事实给出。

产品模型身份（CF-23）写作 `model.id`，只透传回显；型号名写作 `model.name`，用于实际模型调用，两者不得混用。
