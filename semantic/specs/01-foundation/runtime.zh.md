# Runtime

[English](runtime.md) | 中文

本章属于[地基规范](./README.zh.md)。约束写法与编号规则见规范总览。

## Runtime

- **R-01** 备料：取得或接手执行权时，从同一数据库快照读出执行、当前逻辑步、上下文、生效配置及续做所需的工具和阻塞状态。执行开始和每步调模型前按 IB-04 读入收件箱，只在读入提交成功后把消息与生效配置补进内存。后续备料使用 R-06 维护的视图与快照。
- **R-02** 模型插口负责统一重试：除上下文超长交给 R-05 压缩、停止和取消立即退出外，所有模型调用失败（包括 `fatal`、未分类异常、缺少完整终止消息及调用准备失败）都按 `model.max_retries` 的同一预算重试；`fatal` 保留诊断类别，不再表示跳过重试。缺省重试 10 次，允许请求配置覆盖为非负整数，0 表示不重试；次数不含首次调用，因此缺省最多调用 11 次。默认等待依次为 1、2、4、8、16、30 秒，之后封顶 30 秒；适配器声明的建议等待优先，同样封顶 30 秒。模型插口自己记 `model.call`：问一次模型只写一行，在拿到完整回答或不再重试时写入待随行缓冲，与同一步的 `step.started` 一起跟随下一个提交点落库（C-05），不单独提交。内核在落库前即可在本步使用该回答（R-06）。该回答的流水序号在落库提交确认后才写入续接载荷的稳定坐标（PV-08）；确认前不得把未分配的序号当作续接坐标。排过的重试列在这一行的 `retries` 里，保留每次原始失败类别（地基 T-10）。重试不执行半截工具调用。租约仍有效时提交失败，缓冲与本批原样保留并重交，不重问模型（C-05、C-02）。租约失效或续租失败按 L-09 丢弃缓冲，原持有者不写、不重发。下一个提交点之前进程消失后，后继看到库里没有这一步，按 S-07 重问，不是原持有者重发。
- **R-03** 工具插口负责裁决（允许 / 拒绝 / 需要审批）：需要审批返回 Suspended。外部副作用是交给设备或外部工具源之后才发生的效果。有外部副作用的调用，放行后必须先提交 `tool.dispatched` 再交给执行方（C-03、S-02）。BL-12 的挂起路径上，`tool.dispatched` 与 `wait.started` 同一事务后再进入等待（C-03）；该调用是本步唯一未结调用时，同一事务释放租约（L-05）。BL-22 的跳过路径不写 `wait.started`，按跳过结果记 `tool.ended`。执行方声明结果要等时返回 Suspended。执行方交回结果或裁决为拒绝时，工具插口自己记 `tool.ended`（记入待随行缓冲，随下一次提交落地，C-05）。SA-01 的派遣且为本步唯一工具调用时，`tool.dispatched` 与 `tool.ended` 不单独提交，随 `step.ended` 同一事务落地（C-03）。一个工具调用从裁决到结束的行都由工具插口记。
- **R-04** Runtime 在正常执行中用同一个入口生成草稿行。内核通过 `record` 钩子报告步事件。模型插口、工具插口、步边界提醒和 Runtime 的执行收尾也经这个入口生成草稿行。发起方按发生顺序组批，到各提交点整批交给提交口。审批答复、等待结案、压缩及收件箱写入分别走各自生产方的事务入口。
- **R-05** 内核以 FAILED 返回且失败类别是上下文超长（DC-03）：那次问模型记 `model.call(failed)`，Runtime 补 `step.ended(failed)`，再调一次 `run_steps`，由循环顶先压缩；其他失败直接 `run.ended(failed)`。**终止原因统一在 `run.ended.stop_reason`**：一个 `{kind, text}` 对象，所有结局必带——`kind` 是机器枚举（completed 四值见 K-14、`failed`、停止的 `user_stopped` / `parent_stopped`），`text` 是人话，模型提醒正文与它共用生产方文案。引擎生成的固定文案用英文，产品负责按已声明的身份本地化。失败时 `text` 含内核交回的异常原文，缺失或空串使用 `No failure reason was recorded.`。停止时按发起者给出中性文案。不再有独立的 `reason` / `stopped_by` 字段——它们并入 `stop_reason`（`kind=failed` / `user_stopped` / `parent_stopped`），产品只读一个字段。步级的 `step.ended.reason` 不变（那是步的失败原因，不是执行的终止原因）。
- **R-06** 持有执行权期间，Runtime 用该执行的已提交内存视图推进各步，按提交确认增量更新上下文、有效配置、逻辑步和工具状态，同时维护流水水位与视图版本（MB-05）。工具结果先记入待随行缓冲（C-05），内核在本步内即可使用；缓冲随本步收尾与 `step.ended` 合为一次提交，提交确认后已提交视图照常增量更新——工具结果并批只改事务边界，不改这条推进方式。模型回答同样先记入待随行缓冲，与 `step.started` 一起跟随下一个提交点落库（C-05）；内核在本步内即可使用。流水序号在该次提交确认后才进入续接载荷的稳定坐标。正式时间线卡片随落库出现，此前由实时预览展示。草稿与已提交视图独立，失败或回滚保留原快照。正常推进期间不重复装载整份执行快照。有明确的跨节点已提交变更时按步边界与水位补齐，视图出现无法补齐的缺口时由持有者从一致数据库快照恢复。执行结束或执行权失效后停止使用旧快照推进，接手从数据库重新装载。工具结果与步收尾并批不改变已派发无结果的结案：未提交的 `tool.ended` 等于没发生（C-07），已派发无结果仍按 RESULT_UNKNOWN 结案（S-01、S-02）。`model.call` 待随行改变的是下一个提交点之前进程消失：已回答但未落库等于没发生，接手重问模型，不沿用内存中的回答。
- **R-07** 内核循环里的钩子全部由 Runtime 提供。
- **R-08** 模型插口和工具清单每一步都由 Runtime 按当前生效的配置重新给出，配置在步边界切换（CF-03）后，下一步起即生效。
- **R-09** 实时输出由 Runtime 的插口直接推给消息总线，不经过内核：模型插口推模型逐字输出；工具插口转推工具源在执行期间交出的工具实时输出（如 Bash 的标准输出）。每条实时输出带执行编号，工具实时输出另带调用编号。实时输出不进草稿、不进流水，可以丢失（MB-02、MB-06）。
- **R-10** 步边界注入点在 `before_model` 的末尾、写 `step.started` 之前，顺序固定：**调 `step_boundary` 同步钩子（工具与权限规范 HK-10，在读入之前；它的注入写进收件箱，随后被这次读入取出）** → 读入收件箱（`input.received`，source=inbox；只取钩子清单里列出的行与钩子注入行）→ 配置换过就换装（模型插口与工具清单按新配置给出，R-08）→ 换了工具源就补准备（`tools.resolved`，TS-06）→ 依次调用步边界生产方（R-11）→ 一次提交全部注入行并追加进内存上下文；若这次 `tools.resolved` 紧接该提交，与注入行同一事务，排在注入行之前（T-07、T-24）→ 写 `step.started`。执行开始那次读入同样先调 `step_boundary`（锚定唤起消息，注入并入 `run.started` 与读入的同一事务，HK-10），工具源准备保留在 `run()` 开头不动。引擎注入只发生在两个槽位：同步钩子（读入之前、写收件箱）与步边界生产方（换装之后、直接写行）；上下文里的顺序恒为"待读消息 → 钩子注入 → 生产方提醒"。不经过 `before_model` 的步不注入：挂起恢复续做的那一步、接手时已经开着的那一步，变化留到下一个经过 `before_model` 的步边界。注入只在读入点发生：一步之内只有模型回答和工具结果进上下文。
- **R-11** 步边界生产方：实现 `source: str` 与 `at_boundary(只读视图) → 提醒或没有` 的组件，由装配层放进 `StepAssembly.producers`（顺序固定），随配置在步边界一起换装；工具不声明生产方。只读视图提供执行编号、当前步号、代理状态视图（含生效配置、设备状态、`tool_sources`）、按键读工具状态（含 `updated_run`、`updated_step`）；它不能提交、拿不到内存上下文、不读流水。提醒（`Notice`）带 `kind`、`title`、`messages`、可选的 `tool_state_update`；来源键由 Runtime 拼（`{source}:{执行编号}:{步号}`），生产方不给。Runtime 对每个生产方：先在当前边界的已提交视图按来源键核对注入记录（已有就跳过、不调用生产方，V-26），调用 `at_boundary`，把这一边界全部产出放进一次提交，只对真正写进去的行用 `facts.fold.context_entries` 追加进内存上下文。生产方抛出异常时这次执行按失败收尾（K-05），不静默跳过。

<a id="run-ended-reminder"></a>

### 执行结束提醒

一次执行没跑完（失败、被停止，或被预算截断），时间线的执行卡会告诉用户，但模型上下文里原本什么都没有：下一次执行时模型看到的是"问题、半截过程、新消息"，不知道上一次断在哪、为什么断，常会接着上一次的思路往下做，或者把没做完的事当成做完了。执行结束提醒就是写 `run.ended` 的一方顺手留给模型的一句话。

- **R-12** `outcome` 为 `failed`、`interrupted`，或预算到顶的 `completed` 时，写 `run.ended` 的一方必须在同一行带 `message`：一条带标题的 `SystemReminder`（执行结束提醒），折叠按 `content.message` 投进模型上下文，坐标就是这一行。`completed` 只在预算到顶（同一行的 `stop_reason.kind` 是 `max_steps_reached` 或 `max_wall_s_reached`，K-14）时带：那时任务多半没做完，模型下一轮必须知道；正常完成（`model_completed`）与只为压缩而起的执行（`compaction_done`）不带。生产方以固定英文模板生成同源的 `stop_reason.text` 和提醒正文，标题使用 `journal-types.json` 中冻结的英文值。产品负责本地化。折叠和读方不得根据 `outcome` 或 `stop_reason` 自行拼接模型提醒。
  - `failed`：`kind` 为 `run_failed`，标题 `Previous Run Failed`。`stop_reason.text` 为 `Failure reason: {reason}` 或 `No failure reason was recorded.`，正文为 `The previous run failed and did not complete. {text}`。`{reason}` 是生产方收到的失败原因原文，`{text}` 是同一行的 `stop_reason.text`（R-05）。
  - `interrupted`：`kind` 为 `run_interrupted`，标题 `Previous Run Interrupted`。用户停止时 `stop_reason.kind` 为 `user_stopped`，终止原因 `The run was stopped by the user.`，提醒正文 `The previous run was stopped by the user.`。主代理停止时相应为 `parent_stopped`、`The run was stopped by the parent agent.` 和 `The previous run was stopped by the parent agent.`。产品用户经单目标入口停止子代理时，投递声明 `stopped_by=user`，使用用户停止文案。停止发起者由请求生产方明确声明（S-05），写结局的一方只透传，不从来源键、代理是主是子或是否经过投递去推。
  - 预算到顶的 `completed`：`kind` 为 `run_truncated`，标题 `Previous Run Truncated`。`stop_reason.text` 按预算类型写 `The step limit was reached before the task was completed.` 或 `The wall-clock time limit was reached before the task was completed.`，提醒正文为 `The previous run was truncated. {text}`。`{text}` 是同一行的 `stop_reason.text`。具体上限值以配置为准，提醒不记数值。

  `interrupted` 只由停止节点写（S-05）。推进者的内核交回“被中断”时，必须先依据 Runtime 明确声明的节点关闭状态和执行权状态判断：节点关闭按运行设施规范 L-05 交接，不写 `run.ended` 或执行结束提醒；执行权失效按 L-09 一行不写；只有不属于这两种情况、执行权仍有效且没有停止发起者的意外取消，才按 `failed` 收尾，失败原因说明这是意外取消。不得仅凭取消异常把节点关闭解释为业务失败，也不得伪造用户停止。接手续做（S-07）不写 `run.ended`，因此不出这条提醒。

## 异常和边界场景

| 场景 | 结果 | 约束 |
|---|---|---|
| 执行失败、拿得到异常 | `run.ended` 带执行结束提醒，正文含失败原因原文；下一次执行时模型在新消息之前读到它 | R-12、R-05 |
| 装配失败（没有开着的步） | 同样带执行结束提醒，失败原因只在 `run.ended` 上 | R-12、R-05 |
| 执行失败但没有异常 | `stop_reason.text` 为 `No failure reason was recorded.`，同一文案出现在提醒正文 | R-12、R-05 |
| 用户停止执行 | 提醒正文为 `The previous run was stopped by the user.` | R-12、S-05 |
| 主代理停止子代理 | 子代理的模型上下文收到 `The previous run was stopped by the parent agent.`，主代理收到既有的子代理结果 | R-12、S-06 |
| 内核交回被中断、执行权没丢（没有停止发起者） | 非节点关闭的意外取消按 `failed` 收尾，提醒走失败文案；节点关闭按 L-05 交接 | R-12、S-05、L-05 |
| 执行正常完成 | 不带提醒，模型上下文不多一条 | R-12 |
| 步数上限到顶（`stop_reason.kind=max_steps_reached`） | 以 `completed` 收尾，带 `run_truncated` 提醒，正文明确达到步数上限 | R-12、K-14 |
| 墙钟上限到顶（`stop_reason.kind=max_wall_s_reached`） | 以 `completed` 收尾，带 `run_truncated` 提醒，正文明确达到墙钟上限 | R-12、K-14 |
| 只为压缩而起的执行（`stop_reason=compaction_done`） | 以 `completed` 收尾，不带提醒 | R-12、CP-12 |
| 节点崩溃后接手续做 | 不写 `run.ended`，不出提醒 | R-12、S-07 |

<a id="key-trade-offs"></a>

## 关键取舍

- **谁亲手做谁记**。模型和工具插口记录自己产生的事实，内核通过过程事件报告步开始和步结束。步边界与执行收尾由 Runtime 记录。正常执行的草稿统一构造，提交口负责将获准的批次写入流水。
- **`model.call` 待随行**。选了与 `step.started` 一起缓冲，随下一个提交点落库；内核当步使用回答，正式卡片和续接坐标都等提交确认。否掉：模型一返回就单独提交——每步多一个事务。代价是下一个提交点之前进程消失时重问一次模型；工具尚未派发，不丢外部副作用。有外部副作用的工具仍先提交派发再交给执行方。
- **执行结束提醒写在 `run.ended` 这一行里**：选了写结局的一方在同一行带 `message`，沿用工具结果"行带消息、折叠照搬"的投影（`view.context = message`）。否掉：折叠按 `outcome` 与 `reason` 现拼一句——消费方推断，文案散进折叠，停止发起者在行上也没有；否掉：另写一行 `input.received(system_notice)`——同一件事两行，崩在两行之间就有结局没提醒；否掉：作为系统通知投进收件箱——停止后的投递要么唤醒刚被停下的代理，要么不唤醒、等下次读入时才落库，提醒和结局不在同一个提交里。
- **预算到顶仍算 `completed`，但必须写明原因并留提醒**：`failed` 的语义是引擎或基础设施出了故障（产品据此报错、重试），步数、墙钟到顶是配置说了算、模型没出错，改判 `failed` 会让"我配了 50 步"变成每轮报错。但"完成"不等于"做完了"：到顶的这一次任务多半没做完，所以同一行写 `stop_reason`（产品与运维据此判读），并带 `run_truncated` 提醒（模型下一轮据此续做）。否掉：只写 `stop_reason` 不带提醒——模型读不到行上的枚举，下一轮会把没做完的事当成做完了；也否掉：把原因塞进 `reason` 自由文本——消费方要机械分支就得匹配文案。

<a id="glossary"></a>

## 术语表

<a id="terms-coined-here"></a>

### 自造术语

| 术语 | 定义 | 用途 |
|---|---|---|
| 实时输出 | 模型逐字输出和工具实时输出的总称，由 Runtime 的插口直接推给总线 | 让界面边跑边显示；可以丢，不进流水 |
| 插口 | Runtime 交给内核的调用接口：模型插口调模型，工具插口调工具 | 模型和工具的开始、结束由插口自己记 |
| 步边界生产方 | 实现 `at_boundary(只读视图) → 提醒或没有` 的组件，由 Runtime 在注入点调用 | 环境提醒、待办提醒 |
| 注入点 | `before_model` 末尾、写 `step.started` 之前，依次调用步边界生产方并提交它们产出的行的时刻 | 引擎注入的两个槽位之一（另一个是读入之前的同步钩子，HK-10） |
| 执行结束提醒 | 失败或被停止的 `run.ended` 行上带的那条 `SystemReminder`（R-12） | 让下一次执行的模型知道上一次没跑完、为什么 |
