# Wake and advance

English | [中文](wake.zh.md)

This chapter belongs to the [foundation spec](./README.md). For how constraints are written and numbered, see the spec overview.

## Wake and advance

- **W-01** The advancer is the node holding that agent's execution lease; an agent has at most one advancer at any moment.
- **W-02** After every commit and every inbox write, the committer or writer MUST decide once, from `view_agent` and the inbox table:

  | View state | What the committer does |
  |---|---|
  | A run is in progress, nothing suspended, the lease is valid | Nothing; the advancer reads the inbox itself at the step boundary |
  | Suspended, and every pending block of this step has been resolved | Contend for the lease; on winning, resume this step |
  | Idle, and the inbox holds an item that can wake it (D-07) | Contend for the lease; on winning, start a new run |
  | Anything else | Nothing |

  When idle, first filter in the database by wake flag, last run outcome and message kind, then read the identity and title of at most one wakeable item in arrival order (D-07, IB-11). Content such as body text and configuration is left to be fetched when the run intakes it (IB-04).

- **W-03** The advancer obeys W-02 itself: after writing `run.ended` it decides once more, and a message that arrived after the run ended starts the next run immediately.
- **W-04** Suspending MUST release the lease, and after releasing, the releaser also decides once by W-02; the committer that resolves the last block goes on to advance by W-02.
- **W-05** Contending for the same target, at most one succeeds; whoever fails to win exits. The lease governs only mutual exclusion of the execution right and does not check the SA-16 activity cap; advancing an accepted task, resuming from suspension and takeover all contend for the target lease as usual and do not queue behind the entry quota.
- **W-06** Patrol is the fallback: it scans agents that "need advancing, or are idle with a wakeable message in the inbox, but have no valid lease", pending blocks whose deadline has passed (resolved as a timeout per D-04), and pending inbox waits whose inbox already holds a message that releases the wait (resolved per A-06).
  The observer of an inbox wait first filters in the database by message kind, wake flag and source envelope, then decides whether a message exists that releases the wait. The wake flag has one meaning whether the agent is idle or suspended (D-07, A-06): a row without it neither starts a run nor releases a wait, and is left for intake at the normal step boundary; a background-process notice with `wake=false` whose source declares `runtime_ended` is such a row (BP-08).
- **W-07** `view_agent` MUST maintain the two columns "needs advancing" and "earliest deadline", updated on commit, for W-02 and patrol to use; "needs advancing" looks only at runs and blocks. Whether an idle agent has a wakeable message is queried directly from the inbox table (D-07).
- **W-08** Only two places start an advance: the decision after a commit (W-02) and patrol (W-06).
- **W-09** Delivery, patrol and block resolution deliver only wake hints or database query results. The scheduler arranges an independent advance task, and the shared executor moves on to other work once it has delivered. The scheduler owns the task registry and the waiting; a task occupies an in-flight slot from acceptance and releases the slot once its exit is confirmed. On drain, new dispatch stops and accepted tasks are awaited until they have actually ended (EW-06). Facts not advanced during the drain stay in the database, and a successor node takes over by the normal rules. When an advance task fails, the scheduler reclaims that task's registry entry and records the failure; the execution right is still adjudicated by the original credential and the database lease rules.

## 异常和边界场景

> 本表为机器契约值（场景的 `edge:` 字段引用它），在 edge 契约迁入 `contracts/` 之前保持中文。表上方的章节与下方各节的正文是英文权威。

| 场景 | 结果 | 约束 |
|---|---|---|
| 结束关放行后才到的消息 | 推进者写完 `run.ended` 后判断，立即开始新执行 | W-03 |
| 解除阻塞的节点在恢复前崩溃 | 巡检发现需要推进、没有租约，接手恢复 | W-06 |
| 阻塞开始后、释放租约前 `resolve` 已到 | 释放方释放后再判断一次，接着推进 | W-04 |
| 收件箱积压大量不符合唤醒或解除等待条件的消息 | 空闲时按到达顺序选第一条可唤醒项。已挂起时，只要有可解除等待的消息就结束收件箱等待。其余未读消息照常留给执行读入 | W-02、W-06、D-07、IB-11、A-06 |
| 投递泵正在投一条创建子代理的投递时，用户按下停止 | 停止主代理只结束主代理；子代理继续执行，结果投递不占住泵、不唤醒被中断主代理 | W-09、O-05、S-06 |

## Key trade-offs

- **Releasing the lease on suspension**: chosen — the lease is released once an approval or a wait begins, and whoever resolves the last block goes on to advance. Rejected: holding the lease throughout the suspension — approvals and waits can last a long time, so the node would keep renewing and holding the execution right, and a node restart would leave the agent stuck until the lease expires.

## Glossary

### Terms coined here

| Term | Definition | Used for |
|---|---|---|
| advancer | The node that holds the execution lease and is advancing the agent | At most one at any moment |
| patrol | Periodically scanning agents that need advancing or have timed out | The fallback for lost wakes and crashes |

### Industry terms

| Term | Definition | Used in this chapter for |
|---|---|---|
| lease | Time-bounded exclusive execution right | Only one node advances an agent at any moment (facilities spec) |
