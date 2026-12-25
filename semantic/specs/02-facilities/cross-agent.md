# Cross-agent delivery

English | [中文](cross-agent.zh.md)

This chapter belongs to the [runtime facilities spec](./README.md). For how constraints are written and numbered, see the spec overview.

## Cross-agent delivery

A cross-agent delivery = an action recorded in the same transaction as the journal row that triggers it and delivered afterwards to another agent in the same session. Agents do not write to each other inside one transaction: each agent is written only by its own commits, and cross-agent delivery is what "delivers it over".

### The five kinds of delivery

| Kind | Triggered by which row | Delivered to | What is written when it takes effect |
|---|---|---|---|
| Create subagent | The main agent's `tool.dispatched` (dispatch) | A new subagent | The subagent's `session.created` (when background is inherited by dispatch, that row carries `messages`), and one row of the subagent's inbox (the task assigned to it, message kind = user message, SA-08) |
| Follow-up send | The main agent's `tool.dispatched` (follow-up send) | An existing subagent | One row of the subagent's inbox (message kind = user message, SA-05); the content carries the complete config derived at send time from the current parent configuration and the subagent definition, plus metadata.permission_policy and metadata.permission_fragment. Creating a subagent likewise declares these two source fields, written into session.created.metadata and the first user message's metadata; the delivery and retries keep them as-is and query no latest configuration; intake is what updates the effective configuration and permission sources (PM-25, CF-11) |
| Subagent message | The subagent's `tool.dispatched` (send message) | The main agent | One row of the main agent's inbox (message kind = subagent message, SA-13) |
| Return result | The subagent's `run.ended` | The main agent | One row of the main agent's inbox (message kind = subagent result, with a title and the wake flag) |
| Stop subagent | The main agent's `tool.dispatched` (the stop-subagent tool, tools and permissions spec BL-08), or the admission of the product's stop-subagent entry (service interface spec SK-05; this one **has no triggering row**, see the exception in O-01) | The subagent | Winds the subagent down per S-05; the actual stop initiator is declared by the delivery's `stopped_by`: `user` for the product entry, `parent` for the main agent's tool. Stopping the main agent produces no such delivery (S-06) |

### One row of a delivery

| Field | Meaning |
|---|---|
| Delivery id | Primary key; derived deterministically from the triggering row (session + source agent + triggering row sequence number + kind), and at the same time the source key of the target row (a journal row or an inbox row). A product single-target stop and the stop-subagent tool have independent delivery ids; for the same target subagent the first to arrive takes effect first, and a later one is handled as "the subagent is already idle, delete the delivery directly" |
| Kind | One of the five in the table above |
| Session, source agent, target agent | When creating a subagent, the target agent id is derived from the call id by a fixed algorithm (SA-14); retrying the same call derives the same one |
| Content | The row to write when it takes effect, already normalised and validated |
| Attempt count, next attempt time, last failure reason | The failure reason records only a safe error code |
| Claim credential, claim expiry time | Prevents two nodes delivering the same one at the same time (O-06) |

### Rules

- **O-01** Cross-agent deliveries are written only by the commit port in the same transaction as it writes the triggering row (C-08); the kinds are closed to the five in the table above. The only exception is the product entry that "stops just one subagent" (service interface spec SK-05): on admission it writes no journal row, has no triggering row to attach to, records one stop delivery and returns; the delivery id is derived deterministically from the session, the subagent id and the run id at that time (the same subagent can be stopped several times, so the id MUST be located by run, T-14). Apart from this there is no second path that writes a delivery. **A read-only query does not count as reaching**: judging "are there still deliveries in flight" (foundation A-07) is reading this table, and that is not a second consumption entry.
- **O-02** Before the triggering row commits, every check that could "fail deterministically" MUST be completed: the subagent configuration is valid, the agent definition name is in the subagent definition list, the injected background is writable, the content can be normalised, the target subagent of a follow-up send exists. The delivery content is a row that can be written directly; the delivery itself does no further content validation.
- **O-03** Taking effect of creating a subagent, a follow-up send, a subagent message and returning a result = one transaction: write the target agent's rows (journal rows, inbox rows) with the delivery id as the source key, and delete this delivery; writing the inbox obeys foundation IB-03. When the target agent's journal or inbox already has this source key, it is handled as "already taken effect" and the delivery is likewise deleted. Creates, follow-up sends, subagent messages and returned results of different sessions of the same product may share one bounded transaction, at most one per session, verifying identity, claim deadline and predecessor item by item. When any one does not apply, the whole group is rolled back, and only after confirming that no commit was issued can they be handled separately by their original identities. When the shared commit receipt is unclear, the whole group is treated as commit result unknown, relying on the existing delivery recovery. Stopping a subagent is handled separately.
- **O-04** Taking effect of stopping a subagent = forcibly reclaiming the subagent's execution right and winding it down per S-05; the last commit (the subagent's `run.ended(interrupted)`) deletes this delivery in the same transaction. When the subagent is already idle, the delivery is deleted directly. The delivery content obeys `contracts/stop-subagent.schema.json`: the producer MUST give the stop initiator `stopped_by`, the product single-target entry declares `user`, the main agent's stop-subagent tool declares `parent`, and there is no default. The party bringing it to effect uses that declaration for the termination reason of the run, the model interruption, the tool interruption and the model reminder; on replay it also checks the initiator of the already-committed ending, and does not infer from the source agent, the delivery id or the target role.
- **O-05** Driving a delivery: **after the committer's commit succeeds it lights one delivery at once** — the delivery it has just written in the same transaction is delivered on the spot, without waiting for the next patrol round; patrol is only the fallback, responsible for redelivery after crash recovery and backoff retries (P-02). The two drivers go through the same entry, correctness comes from claiming (O-06) and the source key (O-03) for both, and delivering once more is harmless. **The committer only lights; it does not deliver synchronously in its own thread**: a delivery taking effect runs the target agent (possibly a whole run), and delivering synchronously on the committer's thread makes one step of the committer wait for the target run to finish before it can continue — dispatch would degenerate into a synchronous call, exactly what asynchronous dispatch exists to avoid; so what actually delivers is a background delivery executor. **The delivery executor itself, too, MUST NOT run the target agent on the delivery thread** (W-09): the wake after a delivery takes effect is handed to an independent advancing thread, and the pump comes back at once after delivering one to deliver the next — otherwise one create-subagent delivery would occupy the pump for as long as a whole run, the stop-subagent deliveries queued behind it could not go out, and the stop delay would be measured in minutes. A delivery-due hint may be broadcast so that other nodes try earlier; a lost hint does not affect delivery (MB-02). The due scan is globally earliest-first by `(next_attempt_at, recorded_seq)`; the order within a group is constrained by O-09, and the scan continues round by round with a fixed database time and a recorded watermark, so that backoff reordering or continuous new traffic does not lengthen the current round.
- **O-06** Claim before delivering: write a claim credential and a claim expiry time of "current time + 30 seconds"; claiming succeeds only when the delivery is unclaimed or its claim has expired. Claiming only avoids duplicated work; correctness comes from the source key of O-03.
- **O-07** Transient failure (database busy, node crash, the stop-subagent wind-down preempted by another stop node): the attempt count goes up by one, and the next attempt time is pushed back doubling from 1 second, capped at 5 minutes. Cross-agent delivery sets no maximum attempt count and MUST NOT give up on its own; the target cannot be an archived agent, because before a session is archived there MUST be no deliveries on the road (foundation AR-12). A persistent failure reason is declared by the delivery producer as a safe code: `DELIVERY_FAILED` means this taking-effect failed, `WAITING_FOR_PREDECESSOR` means the predecessor of the same group has not yet taken effect; error codes MUST NOT be stored, stored truncated or derived from an exception body.
- **O-08** Abolished.
- **O-09** Deliveries from the same source agent to the same target agent MUST take effect in the order they were produced: while the earlier one has not yet taken effect, the later one MUST NOT take effect.
- **O-10** A delivery that has failed 10 times in a row, or that was produced more than 5 minutes ago and has still not taken effect, MUST be exposed as a fault: the diagnostics list the delivery id, the kind, the attempt count, the last failure reason and the waiting duration; the delivery content MUST NOT be recorded.
- **O-11** Delivery content MUST NOT contain secrets in plaintext; the configuration carries only secret references (CF-07).

An ordinary delivery is driven by a pump outside the transaction or by patrol, and the take-effect entry owns the outermost session transaction. Explicit wind-down archiving (AR-15), when it already holds the same session lock, reuses the same take-effect logic, landing all accepted deliveries and stop-derived results in production order, looking at neither claim expiry nor backoff and calling no model/tool/wake; creating a subagent still keeps the real identity and the queued task. A pump that has claimed re-reads inside the lock; if archiving completes first, it sees the delivery already taken effect and exits. The effect, the stop wind-down and the release of the execution right MUST be committed together with the deletion of that delivery; hints, the result-delivery pump and subsequent advancing run only after the outermost success, and a savepoint release cannot be treated as a commit.

## 异常和边界场景

本表为机器契约值（场景的 `edge:` 字段引用它），在 edge 契约迁入 `contracts/` 之前保持中文。

| 场景 | 结果 | 约束 |
|---|---|---|
| 投递生效的事务提交后、节点崩溃 | 投递已删除，目标行已写入，不会重复 | O-03 |
| 投递生效前崩溃 | 认领过期后被重新投递；来源键保证只生效一次 | O-06、O-03 |
| 投递效果完成、删除投递行之前失败 | 效果与删除一起回滚，重试只生效一次，旧停止不伤新执行 | O-03、O-04、O-06 |
| 提交成功、但这一下点亮没做成（提交方随即崩溃、后台执行者没起来） | 投递行已经落库，巡检到了重试时间照旧投：送达变慢，不会丢 | O-05、P-02 |
| 泵正在投一条创建子代理的投递时，用户按下停止 | 停止主代理不影响子代理；显式单子停止投递及时送达，泵不等待目标整轮执行 | W-09、O-05、S-06 |
| 会话里还有没生效的投递就请求归档 | 拒绝归档；投递的目标因此不会是已归档的代理 | AR-12 |
| 子代理两次执行的结果同时待投 | 先产生的先生效 | O-09 |
| 子代理中途消息和执行结果同时待投 | 中途消息先生效 | O-09 |
| 两个停止节点先后收回同一个子代理 | 先收回的一方收尾提交被拒，按暂时失败重试；重试时子代理已空闲，直接删除投递 | O-07、O-04 |
| 产品与工具显式停止同一个子代理 | 两条投递独立推出编号；先到的收尾，后到的发现子代理已空闲，直接删除投递 | O-04 |
| 投递一直失败 | 持续重试，并在诊断里作为故障暴露 | O-07、O-10 |

## Key trade-offs

- **Agents do not write to each other**: chosen — each agent is written only by its own commits, and cross-agent actions all go through cross-agent delivery, at the cost of one delivery delay. Rejected: writing two agents' journals at once in one transaction — the writes to the other agent would bypass its own advancer, lease and commit port.
- **Delivery follows the commit, patrol is only the fallback**: chosen — after the commit succeeds one delivery is lit at once, without waiting for patrol. Rejected: relying on patrol alone — a delivery ought to follow right behind its triggering row, but pinned to a 5-second patrol round, the subagent id returned by dispatch becomes a fact in the journal only several seconds later, and during that time the subagent list is empty and an inbox wait judges "nothing to wait for". Also rejected: delivering synchronously on the committer's thread — a delivery taking effect runs the target agent, so synchronous delivery amounts to making the dispatcher hang on the subagent's whole run, and asynchronous dispatch degenerates into a synchronous call. The cost is that the delivery executor needs a resident started in the background, falling back to the patrol rhythm automatically when it cannot be started.
- **Delivery never gives up**: chosen — every check that could fail deterministically is moved before the triggering row's commit, leaving a delivery with only transient failures, retried for ever and exposed as a fault when it stays undelivered for long. Rejected: giving up after a maximum retry count — it would quietly lose the subagent's result and the main agent would wait for ever; also once rejected: the exception "discard the delivery when the target is archived" (O-08 was therefore abolished) — replaced by there having to be no deliveries on the road before a session is archived (AR-12), and the delivery has no exception.

## Glossary

### Terms coined here

| Term | Definition | Used for |
|---|---|---|
| cross-agent delivery | An action recorded in the same transaction as the triggering row and delivered afterwards to another agent in the same session | Create subagent, follow-up send, subagent message, return result, stop subagent |
| delivery id | The primary key of a cross-agent delivery, derived deterministically from the triggering row | Also the source key of the target journal row, guaranteeing it takes effect only once |
| claim | A short-lived occupancy mark written before a delivery is sent | Avoiding two nodes doing the same one at the same time |

### Industry terms

| Term | Definition | Used in this chapter for |
|---|---|---|
| exponential backoff | The wait doubles after every failure, up to a cap | Delivery retries |
