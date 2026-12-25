# Rewind

English | [中文](rewind.zh.md)

This chapter belongs to the [foundation spec](./README.md). For how constraints are written and numbered, see the spec overview.

## Rewind

- **RW-01** A rewind target can only be some `run.ended` run boundary or the session origin `cp-0`. Rewinding to the session origin keeps the background declared in the creation fact.
- **RW-02** A rewind is possible only while the main agent is idle and holds no valid execution lease; having obtained the lease but not yet written the run start also counts as busy. If a run is in progress, stop it first. The admission check, appending the rewind row and rebuilding the views MUST complete within one transaction serialised by session identity. Whether a subagent is running does not affect the rewind (RW-10).
- **RW-03** A rewind appends only one row, `session.rewound(to_seq)`; sequence numbers keep rising. The rows from `to_seq + 1` up to this row are the dead zone.
- **RW-04** Dead zones can stack; a rewind MUST NOT return to a row inside a dead zone.
- **RW-05** Rows inside a dead zone still occupy their source keys; a resend after a rewind MUST use a new request id.
- **RW-06** View handling: the four views after a rewind MUST be exactly identical to "recomputing from scratch using only live rows"; the implementation takes full recomputation (clearing this agent's view rows and the "folded up to row N" progress, then folding live rows one by one from journal row 1, skipping dead zones), and writes no separate incremental pruning. Agent state and tool state are likewise recomputed from live rows. Appending `session.rewound` and this recomputation are in the same transaction: either both take effect or not a single row happens — a state where "the dead zone is drawn but the views are still old", or "the views are half-cleared", is not allowed.
- **RW-07** The engine does not undo the external world: device files, requests already sent, outbound messages already delivered and subagents already dispatched are not rolled back.
- **RW-08** Undoing a rewind is not supported.
- **RW-09** Edit-and-resend consists of a rewind and an ordinary send, each with its own request id. The rewind checks the committed `session.rewound` against the authenticated product, session and original request id. Both the first commit and a same-id same-checkpoint retry return `{session_id, request_id, status:"rewound"}`. When the original rewind row enters a dead zone or the session becomes active again, the original success receipt remains valid, and no further rewind is written and later history is not overwritten. Same id with different content returns `REQUEST_CONFLICT`. The product enters the send phase only after checking the session, the original request id and the success status. If the send receipt is lost, only the original send id is observed (SK-03).
- **RW-10** A rewind acts only on the main agent's own journal: subagents are not rewound, not stopped, and need not be idle; results a subagent hands back later still enter the main agent's inbox as usual, even if the step that dispatched it is already in a dead zone.
- **RW-11** Only the main agent can be rewound; a request to rewind a subagent is always rejected.
- **RW-12** A run card declares the rewind target: for an ended run of the main agent, its run card's `rewind_to_seq` is an integer, namely the `to_seq` to pass to the rewind when "dropping this turn and everything after it". Taking the nearest live `run.started` with the same run number before this turn's terminal as the upper bound, take the live `run.ended` with the largest row number before the upper bound. A terminal written by another run after this turn began does not change this turn's rewind target. When a historical terminal has no matching live start row, the terminal itself serves as the upper bound. When there is no earlier live run boundary it is `0` (the journal beginning). Commit and rebuild fold by the same rule; an incremental commit needs only to query the relevant journal coordinates and dead-zone declarations. For a run not yet ended, and for a subagent's run card, the field is `null`. The product only reads this field and MUST NOT compute the target itself from run-card coordinates, journal types or neighbouring cards. The text of the user input that woke this turn is still on that turn's input card (SV-08); no separate field is set.

## 异常和边界场景

> 本表为机器契约值（场景的 `edge:` 字段引用它），在 edge 契约迁入 `contracts/` 之前保持中文。表上方的章节与下方各节的正文是英文权威。

| 场景 | 结果 | 约束 |
|---|---|---|
| 回退准入前已取得执行租约 | 锁内拒绝为 `AGENT_BUSY`；未写执行开始也不允许回退，不产生死区或覆盖新视图 | RW-02、RW-06 |
| 回退已提交但首次响应丢失 | 原样重试返回原成功回执。异内容和其他产品不能取得原回执，后续历史保留 | RW-05、RW-09 |
| 回退到被压缩隐藏的消息之前 | 隐藏标记被校准撤回，消息重新可见 | RW-06 |
| 回退时有子代理在跑 | 照常回退；子代理继续跑，结果照常送回主代理 | RW-10 |
| 回退掉了派遣子代理的那一步 | 子代理仍在会话里、仍出现在子代理面板；主代理之后还会收到它的结果 | RW-10、RW-07 |
| 请求回退某个子代理 | 拒绝 | RW-11 |
| 撤掉第一轮 | 这张已结束执行卡的 `rewind_to_seq` 为 0；用它回退，该轮及之后进入死区 | RW-12 |
| 撤掉中间一轮 | 这张已结束执行卡的 `rewind_to_seq` 是它之前最近的执行边界；用它回退，恰好该轮及之后进入死区，更早的轮还在 | RW-12 |
| 执行还没结束 | 这张执行卡的 `rewind_to_seq` 为 null | RW-12 |
| 子代理的执行已经结束 | 执行卡的 `rewind_to_seq` 为 null | RW-11、RW-12 |

## Key trade-offs

- **A rewind touches only the main agent itself**: chosen — a rewind trims only the main agent's journal, and subagents, like the external world, are not rolled back. Rejected: rewinding subagents together — there is no shared order between agents, so which subagent row the main agent's row N corresponds to cannot be stated, and a running subagent cannot be rewound anyway; also rejected: requiring all subagents to be idle before a rewind — subagents are not rewound to begin with, so waiting for them to be idle is pointless.

## Glossary

### Terms coined here

| Term | Definition | Used for |
|---|---|---|
| dead zone | The stretch of journal that was rewound away | Skipped when computing views |
| rewind target | The `rewind_to_seq` on a run card: the `to_seq` to pass when dropping this turn and everything after it; null when rewinding is not possible | So the product need not find the run boundary itself |
