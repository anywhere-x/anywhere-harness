# 内核

[English](kernel.md) | 中文

本章属于[地基规范](./README.zh.md)。约束写法与编号规则见规范总览。

<a id="kernel-1"></a>

## 内核

<a id="interface"></a>

### 接口

```text
run_steps(ctx, model, tools, hooks) -> Result

hooks: pre_step · compact · before_model · before_tool_batch · stop_before · record
Result.kind: COMPLETED | SUSPENDED | INTERRUPTED | FAILED
Result 字段: context（本次新增的消息）· usage · awaiting（SUSPENDED）· unfinished（INTERRUPTED）· error（FAILED）
过程事件（经 hooks.record 交给 Runtime）: StepStarted · StepEnded
```

- **K-01** 内核代码只允许引用标准库。
- **K-02** 内核在调用之间不得持有任何状态；上下文完整地从外面递进来。
- **K-03** 内核不认识“执行”：`run.*` 行由 Runtime 写；一次执行可以包含多次 `run_steps` 调用。
- **K-04** 内核不认识工具来源：只拿到合并后的工具清单和一个工具插口；模型插口和工具清单每一步都由 Runtime 给出（R-08），内核不得跨步缓存。
- **K-05** 内核只报告步的边界：步开始、步结束经 `hooks.record` 交给 Runtime，内核等 `record` 处理完才继续，不得丢失或跳过；`record` 出错按钩子出错处理，内核以 FAILED 返回。模型和工具的开始与结束发生在插口里，由插口自己记（R-02、R-03），内核不再转报。
- **K-06** 节点崩溃时没有最终结果；接手只依赖流水和视图。

<a id="main-loop"></a>

### 主循环

```text
async def run_steps(ctx, model, tools, hooks) -> Result:
    await finish_open_step(ctx, tools)              # 上次挂起的那一步：先把剩下的工具做完
    while True:
        action = await hooks.pre_step(ctx)          # NORMAL / COMPACT / STOP
        if action is COMPACT: await hooks.compact(ctx); continue
        if action is STOP:
            if await end_gate(action.stop): return Result(COMPLETED, ctx)
            continue
        await hooks.before_model(ctx)               # 读入收件箱
        await hooks.record(StepStarted)
        reply = await model.call(ctx)               # 失败 → Result(FAILED)
        ctx.append(reply)
        if not reply.tool_calls:
            stop = Stop(model_completed, vetoable=not over_limit())
            if await end_gate(stop): await hooks.record(StepEnded); return Result(COMPLETED, ctx)
            await hooks.record(StepEnded); continue
        calls = await hooks.before_tool_batch(reply.tool_calls)
        awaiting = []
        for call in unsafe(calls): settle(call, await tools.execute(call))
        async for call, r in as_completed(safe(calls), tools.execute): settle(call, r)
        if awaiting: return Result(SUSPENDED, ctx, awaiting)
        await hooks.record(StepEnded)
        if over_limit(): return Result(COMPLETED, ctx)
    # 任意位置被打断 → Result(INTERRUPTED, ctx, unfinished)；钩子出错 → Result(FAILED)

async def end_gate(stop) -> bool:
    if not stop.vetoable: return True
    if await hooks.stop_before(ctx): return False   # 钩子出错按“停”
    return True
```

- **K-10** 一步 = 问一次模型 + 执行它这次要的全部工具。接手已有完整模型回答的开放步时，补完未结束的调用后先结束原步，下一次模型调用必须从常规新步边界开始；若当前步已给出没有工具调用的最终回答，就按该回答过结束关，不从历史助手消息猜当前步。尚未完成的模型尝试仍在原逻辑步内重问，不额外开启一步。
- **K-11** 每步开始前必须先调 `pre_step`；压缩是 Runtime 的决定，内核只在循环顶留口子。
- **K-12** 每步调模型前必须调 `before_model` 读入收件箱（IB-04）。
- **K-13** 内核想结束（模型给出没有工具调用的最终回答，或 `pre_step` 说停）时必须先过结束关：只有 `stop_before` 明确要求继续，才否决这次可被否决的结束。结束关不得检查或读入收件箱；未读消息本身不得否决结束、触发当前执行的下一步，或使只为维护而起的执行进入模型循环。未读消息留在收件箱，由上层推进者或巡检按 W-02、W-03、D-07 判断是否开始下一次执行；不唤醒的消息不能仅凭未读自行开启执行。执行开始与普通步边界的读入照常（IB-04、K-12）；显式否决后下一步也照常读入。`stop_before` 出错按“停”处理并留出错信号，不得无声处理：钩子坏了时若按继续，每一步都会白白多问一次模型、一路跑到硬上限（K-14）。结束关能交回三种结果：结束、不结束、**失败**——`stop_before` 里产品同步钩子按声明的 `on_failure: fail` 要求中断时（工具与权限规范 HK-14），结束关以 FAILED 收尾这次执行，与 Runtime 钩子出错同一口径（K-05）；引擎自身的故障仍按“停”处理。
- **K-14** 硬上限（步数、墙钟预算到顶）不得被结束关否决。最终回答到达时同样由 Runtime 按持久预算事实复核：已到顶则把内核提出的结束改为不可否决的预算结束，不调用产品 `stop` 钩子；内核不读数据库。步数判据是 `view_agent.step`（V-19 折叠出的当前步号），不用内存计数：接手续做、审批恢复、溢出重调都读同一个事实，不会少计。到顶的执行以 `completed` 收尾（不是 `failed`：模型没有出错，是这次执行把配置给的预算用完了），但**必须写明为什么结束**——`run.ended.stop_reason.kind` 上写 `max_steps_reached` / `max_wall_s_reached`（`text` 给人话，R-05），并按 R-12 带 `run_truncated` 提醒进模型上下文：到顶的那一次任务多半没做完，下一轮读到这条提醒才知道要接着做。
- **K-15** 工具先过 `before_tool_batch`（可过滤、改写；被滤掉的直接记结果）；剩下的按工具声明（DC-04）分组：有副作用的按声明顺序逐个执行，并发安全的同时派发。
- **K-16** 发给模型的工具结果必须按声明顺序排列，与完成顺序无关；排序由模型插口公共层统一完成（M-04），视图按完成顺序存放。
- **K-17** 工具插口返回 Suspended（审批或等待）时，这一步不结束，内核以 SUSPENDED 返回；再次调用时先由 `finish_open_step` 做完这一步剩下的工具。
- **K-18** 内核没有“上下文超长”分支：模型报超长时内核以 FAILED 返回，由 Runtime 处理（R-05）。
- **K-19** 内核不产生、不转发实时输出：模型逐字输出和工具实时输出由 Runtime 的插口产生（R-09），内核只拿到完整的模型回答和工具结果。

<a id="kernel-messages"></a>

## 内核消息

| 内核消息 | 来源 | 供应商角色 |
|---|---|---|
| `SystemMessage` | 系统提示 + 产品指令（来自配置） | `system` |
| `UserMessage` | 用户输入 | `user` |
| `SystemReminder` | 引擎中途注入的信息（子代理结果、后台进程结局、工具源不可用、继承背景边界……） | `user`，包在 `<system-reminder kind="…" title="…">` 里（M-07） |
| `SummaryInfo` | 压缩后的摘要，代替切点之前的历史 | `user`，包在 `<summary-info covered_until="…">` 里（M-08） |
| `AssistantMessage` | 文本 + 思考 + 工具调用 | `assistant` |
| `ToolMessage` | 工具结果（按调用编号配对） | `tool` |

- **M-01** 内核消息词表封闭为 6 种；出现第 7 种必须报错。不设开发者消息。
- **M-02** 流水、视图、内核只使用内核消息；供应商角色只在模型插口适配器里出现。
- **M-03** 已经进入已提交 `model.call` 消息的每个工具调用编号，最后恰好有一条 `ToolMessage`，被打断也要补一条；到 `step.ended` 时这一步已写入消息的配对必须完整。模型已完整回答但尚未落库时被停止，未派发的工具调用不进入 `model.call` 的消息，不写 `tool.ended`，不为它们补 `ToolMessage`（S-05、C-05）。已提交 `model.call` 里的提议尚未派发时，仍按停止收尾补 `tool.ended(interrupted · not_started)` 与对应 `ToolMessage`。模型在另一次回答里交回已经用过的调用编号时，模型插口在写入 `model.call` 之前给这次调用换一个还没用过的编号；流水里的助手消息、派发与结局都用这个新编号。没撞上的编号保持模型给出的原值。
- **M-04** 模型插口公共层在调用供应商适配器之前，把每条助手消息后面那段工具消息按这条助手消息里工具调用的声明顺序重排；供应商适配器不得各自重排。
- **M-05** `AssistantMessage` 必须带这次模型调用的耗散与用量：`usage`（prompt / completion / total / cached / cache_creation 各 token 数）、`model`、`finished_reason`、`latency_ms`（调用开始到结束）、`ttft_ms`（调用开始到第一个输出增量）、`throughput_tps`（输出 token 数除以生成时长，剔除首 token 等待）、`reasoning_ms` / `content_ms` / `tool_ms`（思考、正文、工具调用三段各自首末增量的时间跨度，没有该段就是 0）。字段由模型插口累积响应时填好，内核不改写；`0` 表示没记录，不参与展示。一次执行的用量是各次 `model.call` 的 `usage` 之和。

- **M-06** 消息里的媒体数据只有一种形态：`Attachment`（设备文件引用——device_id、path、mime_type、filename、size；可带生产方按尺寸声明的 tokens_estimated，缺省 null 为未知）。`UserMessage` 与 `ToolMessage` 可带 `attachments` 列表；base64 / 原始字节**永不进消息正文、永不落流水**——用户消息的图片在入界物化到设备（写盘后只存路径引用，SK-11），工具读图片落设备媒体文件后以附件引用返回（TL-13）。模型插口投影时按当前生效配置的 `model.input_types` 过滤（fnmatch 模式匹配）：允许的媒体进供应商内容块（如 OpenAI 的 `image_url` data URI），不允许的**不静默丢弃**——降级为提示文本块（模型可见"有此附件、为何没进来"）。

- **M-07** `SystemReminder` 交给模型时必须有独立身份：正文包在引擎标准提醒标签里，属性写明消息类别与标题——`<system-reminder kind="subagent_result" title="任务标题" agent_id="c-1">结果正文</system-reminder>`。来源只取生产方声明的 `payload.origin`：子代理消息与结果导出 `agent_id`；后台进程导出 `process_id/device_id/call_id/outcome`；未声明不补猜，其他载荷不导出属性，也不得覆盖 `kind/title/by/occurred_at`。所有属性统一经 `reminder_text` 转义。标签外不追加别的说明，标签内是这条提醒的原文经 XML 正文转义后的表示，来源正文保持不变。这与停止收尾给被打断的工具结果、模型输出包的标签是同一族（S-05：`kind` + `by`）。模型因此能机械分出"引擎替谁转达的提醒"和"用户说的话"：子代理结果、后台进程结局、步边界注入都不得以光秃秃的用户文本到达模型。标签文本只由一处构造给出（内核消息契约的 `reminder_text`，`provider` 公共层的 `reminder_wire_text` 取它的 kind 与标题），三个适配器共用，不各自拼；独立提醒消息的 wire 位置固定为用户位、留在对话里它到达的那一处；所属消息的追加提醒按 M-09 与原文并列（PV-04、Q-0036）。

- **M-08** `SummaryInfo` 交给模型时同样有独立身份：内容包在 `<summary-info covered_until="…">固定引导\n\n摘要正文</summary-info>` 里（`covered_until` 记录切点的行号，同一行中从切点起的条目仍保留原文，见 CP-04；没有就不写属性），由内核消息契约的 `summary_text` 一处构造。标签内先放引擎固定引导，再放模型生成的摘要正文：直接告诉智能体下面是较早经历的回忆，已经发生的事情被整理成摘要；这份摘要只概括较早的部分，读完应继续按顺序读后面的消息，新进展、要求或变化会补充或更新信息，应结合后面的消息判断当前情况并沿着已有进展继续。引导不依赖摘要模型生成，只在发送给模型时添加，不写回 `SummaryInfo.content`，反复投影或序列化不累积引导；引导与正文统一转义 XML 结构字符，标签外不追加说明。三种协议共用该包装与引导，wire 位置都在用户位、留在对话里它到达的那一处（PV-04）；这段开头引导与 CP-18 留在压缩发生位置的提醒各自保留。模型因此分得清较早历史与后续消息，产品也不会把摘要画成用户输入。

- **M-09** 发给模型的来源边界必须由原始消息类型决定：所有 `UserMessage`（含主代理发给子代理的消息）包在 `<user>…</user>`；`ToolMessage` 的文字、图片和协议拆出的图片消息包在 `<tool-result>…</tool-result>`。用户与工具正文逐字放入包裹，允许包含同名标签和任意字面实体，带图片时同样适用。产品决定提交的正文如何编码（SK-03）。引擎自己生成的属性值仍按 XML 规则序列化。模型协议的工具结果结构承载调用归属。引擎不解析正文已有标签、不用协议角色反推原始消息来源。引擎给 `ToolMessage` 或 `AssistantMessage` 追加的说明必须保存为独立 `system_reminders` 数组（元素为 `SystemReminder`），模型投影才将它们格式化为并列的 `<system-reminder>` 标签。工具、MCP 与用户原文不能声明或伪造这个字段；生产方的结构化消息与序列化是唯一权威。

- **M-10** 四类既有XML包裹必须补时间：`user.received_at` 是服务端首次成功入箱时间（IB-02），历史用户消息保留有效原 timestamp，缺失或 0 为 unknown；`tool-result.ended_at` 是工具结果记录时间，`system-reminder.occurred_at` 是提醒所属事件记录时间，`summary-info.generated_at` 是摘要完成时间。统一按宿主机本地时区格式化为可读时间 `YYYY-MM-DD HH:mm:ss`（如 `2026-11-09 16:29:53`），精确到秒，不带 `T`、毫秒或时区后缀。消息时间仍以 epoch 秒保存；仅在 Provider 组装上下文时格式化，取引擎进程所在宿主机的本地时区，不读设备声明的时区、也不按请求推断；宿主机时区与设备时区由业务方保证一致，引擎不校验。比较、排序、耗时一律按原始 epoch 秒，绝不按展示字符串。用户消息保留其入箱事实写入的timestamp（历史有效值原样保留，缺失或0为unknown），其他消息时间由流水occurred_at经同一折叠规则赋予消息timestamp，可靠的继承原时间保留；未知写unknown，禁止用当前时钟冒充历史。ToolMessage可空duration_ms为派发至终局的调用历时，排除审批、包含工具自身等待；未派发或时间事实无效为unknown，合法0必须保留。现有execution_time_ms不代替这个历时。系统消息和助手正文不新增包裹，XML不增加call_id或name等身份属性。三协议共用格式化，纯文本和媒体边界一致，本轮内存消息、持久视图及重建必须同源。

- **M-11** 用户消息带**读入时机声明** `mid_run`：执行已开始后的步边界读入的用户消息，在内核消息、`input.received` 正文内的消息列表与模型 wire 上都带 `mid_run=true`；执行开始那次读入（IB-04 的 run-opening 批）不带。声明由**读入方（生产方）**在读入事务里打上，且必须在编码 `input.received` 正文之前完成——流水正文与上下文视图携带同一声明，归档恢复后不丢。模型 wire 上以 `<user received_at="…" mid_run="true">` 属性表达；旧记录没有该字段按 false 处理，消费方不得从位置、时间或正文推断时机。机器投递不加：它们已有自己的 `kind`（M-07），且子代理结果中途到达属正常流，不触发"先回应"。产品读面按需透传该字段。

## 异常和边界场景

| 场景 | 结果 | 约束 |
|---|---|---|
| 执行快结束时收件箱有新请求 | 当前执行照常结束，消息留在收件箱；上层按唤醒规则判断下一次执行 | K-13 |
| 结束时收件箱只有不唤醒的消息 | 不续跑当前执行，也不凭此自行开始下一次执行 | K-13、W-02 |
| 结束关的 `stop_before` 出错 | 按停处理并留信号，不让坏钩子把执行拖到硬上限 | K-13、K-14 |
| 并发工具按完成顺序结束 | 视图按完成顺序存；发给模型前统一按声明顺序重排 | K-16、M-04 |
| 摘要已保存并重复发送给不同模型协议 | summary-info 标签内固定引导先于正文，说明较早回忆与后续消息的关系；三协议一致，保存正文不变且不因重复投影累积引导 | M-08 |
| 接手已有模型回答但尚未结束的步 | 只补未结束工具并结束原步；新模型调用先经过预算、步边界读入与钩子，当前最终回答不被历史工具回答替代 | K-10、K-11、K-12、K-14、CF-03 |
| 执行开始后用户消息在步边界被读入 | 消息带 `mid_run=true` 到达模型，流水正文与上下文视图同值；执行开始批读入的消息不带 | M-11、IB-04 |
| 归档后恢复会话 | mid-run 声明随 `input.received` 正文原样恢复，重建的上下文与模型 wire 保持同一标记 | M-11、IB-10 |

<a id="key-trade-offs"></a>

## 关键取舍

- **结束由当前执行的结果决定**：最终回答后按结束关收尾，未读消息留给上层按唤醒规则安排下一次执行。否掉：只要收件箱非空就否决结束——持续到来的消息会把已经答完的执行拖成更多模型调用，也会把纯维护执行带进正常模型循环。
- **工具结果顺序在插口公共层处理**：选了视图按完成顺序存放，发给模型前由模型插口公共层统一按声明顺序重排。否掉：视图里为每个调用预留占位条目、按声明顺序存——要多一种“占位”状态并在结束时回填；也否掉由各供应商适配器各自重排——同一段逻辑写多份，容易不一致。
- **时间按宿主机本地时区写成可读格式**：模型用 `YYYY-MM-DD HH:mm:ss` 直接读取当地日期和时间，时区一致由业务方保证。Provider 只格式化已有时间戳，不改变存储精度，也不用当前时间替代历史消息时间。

<a id="glossary"></a>

## 术语表

<a id="terms-coined-here"></a>

### 自造术语

| 术语 | 定义 | 用途 |
|---|---|---|
| 一步 | 问一次模型 + 执行它这次要的全部工具 | 内核的工作单位 |
| 结束关 | 内核结束前判断 `stop_before` 是否明确否决的检查口 | 保留产品续做要求，不读入未读消息 |
| 过程事件 | 内核经 `record` 交给 Runtime 的步开始和步结束 | Runtime 据此记 `step.started` / `step.ended` 草稿；不得丢失 |
| 硬上限 | 步数、token 预算的上限，不可否决 | 保证执行一定会停 |
