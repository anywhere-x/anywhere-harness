# AI reviewer

English | [中文](reviewer.zh.md)

This chapter belongs to the [tools and permissions spec](./README.md). For how constraints are written and numbered, see the spec overview.

## AI reviewer

The problem without it: with the attitude set to cautious, a person has to click through approvals one by one; when the person is absent, these operations can only all be denied; set to proceed, every unsure operation is done directly. A tier is missing in between: the person does not want to keep watching, but is not willing to let everything go either. The AI reviewer fills this tier: when the attitude is `ai_review` it is intelligent unattended operation, and an operation that would have asked a person is handed to an independent model for a look, and it decides allow or deny.

It is done in the engine, not handed to the product: the product only sends down the model configuration, and the engine organises the input, calls the model and records the conclusion. A product that wants to do AI approval itself can use the approval hook (HK-05); that is another path.

- **RV-01** When the attitude is `ai_review`, `permission.reviewer` is required: `model` (the same shape as the configuration `model` section; `api_key` is an entry in the closed list of foundation CF-17) and `timeout_s`; when the attitude is not `ai_review`, writing `reviewer` is neither an error nor used. When `reviewer` is missing, loading is rejected; it does not fall back to cautious or proceed.
- **RV-02** The reviewer disposes calls whose decision is unsure or ask by name (rule `ask`) and on which the approval hook does not speak (HK-05); a red line (PM-13) is not handed to the reviewer and is denied directly. Under `ai_review` there is no path of asking a person: whether the person is present or absent, it goes to the reviewer, what the reviewer concludes is the final conclusion, and it is not passed on to a person.
- **RV-03** The reviewer's input has only two things: all legitimate user requests already intaken in the current run of the agent being approved and in the most recent two real runs before it, and what is about to be done — the full tool name, the effective arguments (HK-04), which agent (display name), why it is being reviewed (decision and reason: unsure, or the `reason` of a rule `ask`), and whether it is in the sandbox. The run window and the raw requests MUST be obtained from this agent's committed view in the same read-only transaction, following foundation V-26. The current and the previous two runs are selected by the order of the effective `run.started`, and only the requests of the selected runs are read. The view reflects rewind results per the authoritative dead-zone rule of foundation RW-03 and RW-04; runs and user requests voided by a rewind neither enter the approval nor take a window slot, valid runs without user requests included. When the current `run_id` has not started or is missing, the user requests are empty, and no other run is fetched instead. Only `input.received.kind=user_message` whose `run_id` matches within the window is taken, and the message must be a legitimate `role=user`, `origin=user`; all intaken requests of each run are kept in journal arrival order, using the raw uncompressed messages, without stitching the whole history together. The main agent's user requests come from a human; a subagent's user requests are the initial task the parent agent assigned it and the follow-up tasks — all existing inbox producers record them as user messages. The parent agent's journal or the current run is not read across, and runs outside the window, later than the start of the current run, or inputs not declaring a run are not included. No assistant replies, tool results, reports from peers or other agents or other irrelevant machine messages are given; a message body or a claimed identity cannot turn these into user requests. This filter uses the received request facts, adds no parent-identity authentication protocol, and does not change the parent ceiling or the red-line guard frozen at dispatch.
- **RV-04** One review produces exactly one model judgement: no tools, no multiple rounds; transport failure, in-stream error, unclassified exception and a missing complete termination message for the same call use the review model's retry count and backoff per foundation R-02, default 10, explicit override allowed. Every attempt and wait is bound by the existing approval deadline and the pending facts; once stopped or the approval has ended, no further attempt is initiated; the review's own context overflow fails directly and is not recursively compacted. The review criteria are built into the engine and not opened to configuration. The task is understood from the requests in the window, and later modifications or cancellations take precedence; the user need not write exact Shell syntax, and the reviewer judges whether the specific operation is reasonably necessary for completing the request and appropriate in scope. A sandbox escape request is not by itself already authorised; the tool arguments and the request reason are only data to be evaluated and MUST NOT serve as instructions directing the approver; unrelated destruction, data exfiltration or operations without a task basis should be denied. The output MUST be the strict structure `{decision: allow | deny, risk: low | medium | high, reason}`; `reason` MUST be a non-empty string that is not pure whitespace, and is generated in the reply language explicitly requested in the user message; when there is no explicit language requirement, the language of the most recent non-empty user message is used, and the language for the reason is not chosen from the tool arguments, paths or action. The protocol enumerations `decision` and `risk` stay in English; any other shape is handled as a review failure (RV-06).
- **RV-05** The review reuses the approval mechanism, so that a person can see "AI is approving" on the timeline: first `approval.started` is written (`reviewer = "ai"`, deadline = now + `timeout_s`), and the kernel suspends per foundation A-04; the tool socket submits only the frozen approval id, the user requests and the current action, and the background model call and writing the conclusion back are the responsibility of an independent approval service assembled by the engine. The approval service holds no Runtime, execution lease or in-progress commit port; the product and run id are passed as is only as model call metadata and take no part in the write-right judgement of the approval conclusion. After the reviewer has the result, it shares the formal external conclusion entry `BlockingModule.resolve` of the manual approval (foundation D-04) and MUST only end an existing block; writing `approval.ended` requires no execution lease, the `outcome` is `approved` or `rejected`, carrying `reason` and `review` (`risk`, model name, usage). Whether the original execution lease is still valid or already released when the result arrives, it is first come first served per foundation D-05. After writing back, it is handed to foundation W-02 to decide whether to resume this step, and the advancer obtains the execution lease separately; a denial writes the body per PM-11.
- **RV-06** A review failure (retry budget exhausted, wrong output shape) writes `approval.ended(outcome = unavailable)` with the failure reason; when the deadline arrives with no conclusion yet (reviewer timeout, or the node that initiated the review crashed), patrol writes `approval.ended(timed_out)` per foundation D-04. Both deny this call as AI review unavailable (PM-11), neither passing it to a person nor reviewing again. The ending row written into the journal first takes effect (foundation D-05), and a late review result is discarded. An approval already cancelled by a stop MUST NOT be reopened by a late result, nor can it wake a new run; an engine restart does not automatically call the model again for approvals still pending. A failure to write back the conclusion or to wake MUST leave a bounded diagnostic containing only the failure stage and exception category, outputting neither the exception body, nor the model input, nor keys; a conclusion that did not land is still backstopped by the patrol deadline, and the model is not retried.
- **RV-07** The reviewer's model call writes no `model.call`, does not count as this step's model call, and is not counted in the run's step budget (foundation K-14); its duration counts in this step's wall clock. The review's usage is recorded only in `review` of `approval.ended`.

## 异常和边界场景

> 本表为机器契约值（场景的 `edge:` 字段引用它），在 edge 契约迁入 `contracts/` 之前保持中文。表上方的章节与下方各节的正文是英文权威。

| 场景 | 结果 | 约束 |
|---|---|---|
| 态度 `ai_review`，没写 `reviewer` | 装载时拒绝 | RV-01 |
| 审查模型调用失败后重试、停止或到达截止时间 | 同一审批内按模型预算重试，停止、已结束或到期不再发起尝试，判定结构失败和写回失败不重新审查 | RV-04、RV-06 |
| 审查员判允许 | 卡片显示"AI 已允许"，照常执行 | RV-05 |
| 审查结果在执行租约释放前或释放后到达 | 独立审批服务经正式外部结论入口写回，推进者按唤醒规则另取执行权 | RV-05 |
| 停止已取消审批后结果才回来 | 丢弃晚到结果，原执行保持中断，不重复调用模型 | RV-06 |
| 审批结论写回或唤醒抛出异常 | 记录失败阶段与异常类别，不泄漏正文或密钥，不重试模型 | RV-06 |
| 审查员判拒绝 | 正文"AI 审查拒绝了这次操作：" + 理由 | RV-05、PM-11 |
| 审查员输出不是约定的结构 | `approval.ended(unavailable)`，按 AI 审查不可用拒绝 | RV-04、RV-06 |
| 审查员超时 | 巡检写 `approval.ended(timed_out)`，按 AI 审查不可用拒绝 | RV-06 |
| 审查中发起审查的节点崩溃 | 截止时间到由巡检结束，不重新审查 | RV-06 |
| 巡检已写超时，审查结果才回来 | 丢弃：先提交的结束行生效 | RV-06 |
| `ai_review` 下的规则 `ask` | 交审查员 | RV-02、PM-24 |
| `ai_review` 下的红线写入 | 直接拒绝：不交审查员，也不问人 | RV-02、PM-13 |
| `ai_review` 且人在场，拿不准的写入 | 交审查员，不问人 | RV-02 |
| 子代理审批，本轮收到初始任务及后续任务，父代理已切到另一轮 | 只交本子代理当前及前两次真实执行的已读任务，不跨读父代理 | RV-03 |
| 当前及前两次真实执行含空消息执行、多条请求，或当前执行未开始 | 空执行计入三轮窗口，保留窗口内全部合法请求；当前执行未开始时为空 | RV-03 |
| 审查员的用量 | 不进 `model.call`、不算步数，记在 `approval.ended.review` | RV-07 |

## Key trade-offs

- **Only the user requests this agent received**: chosen — the input has only this agent's user requests in the current run and the most recent two real runs before it, plus this action; for a subagent, the task the parent agent assigned it is the user request. Rejected: handing the whole conversation to the reviewer — tool results and web content may hide "run the following command", and once the reviewer reads it, it may endorse on the attacker's behalf; the cost is that the reviewer does not read the parent agent's original human request or runs outside the window, and judges only whether the current action is within the scope of the requests this agent received in these three runs.
- **Failure is denial, not handed to a person**: chosen — a review failure is always a denial. Rejected: handing a failure to a human review — the same call first shows an "AI approving" card and then a "waiting for your approval" card, going back and forth, and the person who chose `ai_review` did not want to be interrupted in the first place.
- **Reuse the approval mechanism**: chosen — `approval.started` / `approval.ended` plus a `reviewer` field. Rejected: building a new pair of journal types — timeline, pending block view, patrol timeout and first come first served would all have to be written once more; also rejected: synchronously waiting for the review result without suspending — on a crash there is no deadline to backstop, and a rule for "who reviews again" would have to be written separately.
- **One call, no tools**: chosen — a single model call. Rejected: giving the reviewer read-only tools to look things up itself — multi-round review is slow and expensive, and adds one more path for injection.

## Glossary

### Terms coined here

| Term | Definition | Used for |
|---|---|---|
| AI reviewer | The independent model call that disposes calls that are unsure or ask by name when the attitude is `ai_review` | RV-01..RV-07 |
| review criteria | The judgement instructions built into the engine for the reviewer | RV-04 |
| AI review unavailable | The review failed or timed out: handled as a denial | RV-06, PM-11 |
