# Patrol

English | [中文](patrol.zh.md)

This chapter belongs to the [runtime facilities spec](./README.md). For how constraints are written and numbered, see the spec overview.

## Patrol

Patrol is the fallback: normally, the decision after a commit (W-02) has already started the agents that need advancing; patrol only picks up what was missed.

- **P-01** The main process of each deployment instance MUST trigger one background patrol at once on startup; afterwards it runs one round every 5 seconds, with the phase of the period staggered at random. An execution process MUST NOT start another global patrol; after the main process scans to an agent it only dispatches an id hint, and the execution process rereads and claims and advances through L-01/S-07; a dispatch returning does not mean it has been executed. A trusted single-process embedding may still use the original local advancing callback. Each deployment instance has its own patrol, and no global master node is elected. Patrol has no privileges: blocking and delivery still call the same `resolve` (D-04) and delivery (O-05) entries, and concurrency safety comes entirely from the database entries.
- **P-02** Each round scans three kinds of objects, at most 100 of each, earliest-expiry-first. The query first limits the candidates inside the storage; it cannot read out all the history first and then truncate in the caller. Blocking candidates are read only from the `view_agent.blocks` whose authoritative fold is maintained in the same transaction; agents with non-empty blocks have a local index, only current pending blocks are expanded, and ended journals are not periodically rescanned. The public history paired read keeps its original history semantics and bears no production patrol. The filtering work of the current candidate set grows with the amount of unfinished work, not with the amount of completed journal. Archive maintenance reads at most 100 due-block candidates per round by deadline and by session and agent order, and the cursor advances by the items actually read; a same session is still reviewed as a whole and cleaned up in one transaction, and its number of agents is not truncated. Candidates are filtered by the storage on persistent facts: a valid lease is not selected, and an idle agent counts only an explicitly wakeable inbox message; expired leases go by expiry time first. Each kind of scan independently keeps this node's stable sort position, continues by batch and wraps around at the end; a failed object does not hold up the next batch, a restart scans from the beginning, and no patrol progress table is added. Agents are scanned by the two-part identity of session and agent, and the number of agents within some session is not truncated. The storage gives the sort key at the same time; patrol only continues with that key and fills in no expiry time itself:

  | What is scanned | Basis | Action |
  |---|---|---|
  | Agents that need advancing, or are idle and have a wakeable message in the inbox, and have no valid lease | The "needs advancing" column of `view_agent`, inbox table + lease table | The main process dispatches an id hint, the execution process goes back to the database to contend for the lease and advance; a trusted single-process embedding may call the same advancing entry directly |
  | Pending blocks whose deadline has passed | `view_agent.blocks` of the authoritative fold, expanding only non-empty current blocks | Call `resolve` with timed_out |
  | Cross-agent deliveries whose retry time has come and that are unclaimed | The "next attempt time" of the cross-agent delivery table | Deliver |

- **P-03** "Needs advancing" is maintained by the fold function (W-07), and is true if and only if: a run is unfinished and nothing is suspended; or it is suspended and all the blocks of this step are resolved. Whether an idle agent has a wakeable message is not in this column; query the inbox table directly (D-07).
- **P-04** When some object fails to be handled within a round, record a diagnostic and skip it, without affecting the other objects of the same round.
- **P-05** Patrol MUST NOT write the journal or the views directly; advancing-related actions go through the commit port, and cross-agent delivery goes through O-05. Out-of-band notification does not go through patrol (H-05).

The longest time from a crash to being taken over ≈ lease validity period (30 seconds) + one patrol interval (5 seconds).

## 异常和边界场景

本表为机器契约值（场景的 `edge:` 字段引用它），在 edge 契约迁入 `contracts/` 之前保持中文。

| 场景 | 结果 | 约束 |
|---|---|---|
| 两个节点同时巡检到同一个代理 | 只有一个抢到租约，另一个退出 | L-01、P-01 |

## Key trade-offs

- **Patrol has no privileges**: each deployment instance runs one global patrol by its own main process, an execution process goes through the original advancing entry by id hint, and concurrency safety is guaranteed by the database lease, `resolve` and the source key. Rejected: electing one master node across all deployments to patrol exclusively, and opening a channel for patrol to write the journal and views directly; the former adds election and failover, the latter bypasses the commit port. Centralised scanning within one service only reduces duplicated work, and adds no execution permission or global leadership.

## Glossary

### Terms coined here

| Term | Definition | Used for |
|---|---|---|
| patrol | The main process of each deployment instance periodically scanning the objects that need advancing, have timed out or await delivery | The fallback for lost wakes and crashes |
| needs advancing | The column in `view_agent` indicating that someone should advance the agent | The scan basis of patrol |
