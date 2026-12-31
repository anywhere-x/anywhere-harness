---
title: Engine foundation: kernel, Runtime and journal
artifact: design
carrier: markdown
---

# Engine foundation: kernel, Runtime and journal

English | [中文](README.zh.md)

This spec is the authoritative specification of the engine foundation.

Constraints are identified by id, written uniformly as "MUST / MUST NOT". Once published, an id is never reused; when a constraint is abolished its id is kept and marked "Abolished".

## Chapters

| File | Content |
|---|---|
| [`principles.md`](./principles.md) | Global principles |
| [`journal.md`](./journal.md) | Journal |
| [`journal-types.md`](./journal-types.md) | Journal types |
| [`kernel.md`](./kernel.md) | Kernel, kernel messages |
| [`providers.md`](./providers.md) | Model provider protocols |
| [`runtime.md`](./runtime.md) | Runtime |
| [`views.md`](./views.md) | Views |
| [`config.md`](./config.md) | Configuration |
| [`tool-sources.md`](./tool-sources.md) | Tool sources |
| [`blocking.md`](./blocking.md) | Approval and wait |
| [`delivery.md`](./delivery.md) | Delivery |
| [`wake.md`](./wake.md) | Wake and advance |
| [`stop.md`](./stop.md) | Stop and takeover |
| [`compaction.md`](./compaction.md) | Compaction |
| [`rewind.md`](./rewind.md) | Rewind |
| [`fork.md`](./fork.md) | Fork and background injection |
| [`subagent.md`](./subagent.md) | Subagents |
| [`archive.md`](./archive.md) | Archive |
| [`telemetry.md`](./telemetry.md) | Telemetry and diagnostics boundary |

Each chapter carries its own edge and boundary scenarios, key trade-offs and glossary. Constraint ids are unique across the whole spec; cross-chapter references write the id directly.

## Layers

The chapters of this spec belong to the three layers and the kernel (the "spec layering" of the repository `README.md`):

| Layer | Chapters |
|---|---|
| Facts layer | Principles, journal, journal types, views, configuration, archive, delivery, inbox intake |
| Orchestration layer | Runtime, approval and wait, the advancing side of wake and advance, stop and takeover, compaction, rewind, fork and background injection, subagents, tool sources |
| Kernel | Kernel, kernel messages |

The wake decision (the four-row decision of W-02) belongs to the facts layer; advancing (contending for the lease, getting running) belongs to the orchestration layer.

## Problems and goals

Without a unified foundation, the same thing ends up scattered across several state tables: run state, activity in progress, an external-action ledger and a delivery ledger each have a copy, recovery and takeover have to stitch them together, and one table written wrong makes the result inconsistent.

Goals:

1. **One source of truth**: everything that happens to an agent is recorded only in its journal, and everything else is computed from the journal.
2. **A replaceable, testable kernel**: the kernel only does "call the model and call tools step by step", touching no database and holding no state across calls.
3. **Takeover at any moment**: after a node crashes, a new node continues by reading only the journal and the views, depending on no old node's memory.
4. **Checkable rules**: every constraint can be turned into a test or a gate.

## Scope and non-goals

Covers: sessions and agents, global principles, journal and commit port, journal types, kernel interface and main loop, Runtime responsibilities, kernel messages, views and rebuilds, configuration, tool sources, approval and wait, delivery ownership, inbox, wake and advance rules, stop and takeover, compaction, rewind, fork and background injection, subagents, archive, table list.

Not covered:

- The concrete mechanism of leases (preemption, renewal, expiry decision, credential verification), patrol, cross-agent delivery, out-of-band notification, request deduplication, background-process registration: see the [facilities spec](../02-facilities/README.md). This spec fixes only who advances and when it is triggered.
- The external integration layer, authentication and the product protocol (integration layer design).
- Storage of and references to "large content" such as oversized tool results.
- Migration steps for the existing engine code.

## Sessions and agents

A session has one main agent, and the main agent can dispatch subagents to do things. They share the session id but each works on its own: each agent has its own journal, execution right, inbox and state, and they are connected only by messages. This lets subagents and the main agent run at the same time, and one agent's problem does not scramble another's records.

- **AG-01** Session = one main agent plus all the subagents it has dispatched; a session has exactly one main agent. The session id is fixed when the session is created (facilities spec RQ-02), and the agents in the session share it.
- **AG-02** An agent is the unit of journal, execution right, inbox and the four views, identified by (product id, session id, agent id), the agent id being unique within the session. The main agent's agent id is given by the product when the session is created; a subagent's agent id is derived deterministically from the call id that dispatched it (SA-03).
- **AG-03** Every agent owns its own journal. The main agent's creation fact starts from 1, and afterwards the main agent and subagents of the same session share the numbering position (J-03). Ordinary execution writes only this agent's journal, contacting other agents through cross-agent delivery. Session archiving, unarchiving and fork handle session-wide journal uniformly per their own constraints.

## System boundary

```text
上层（受理 · 调度 · 接手）
   │ 请求 + 配置                         ▲ 实时输出（插口直推，不进流水）
   ▼                                     │
Runtime（备料 · 包插口 · 记草稿）────────┘
   │ 上下文 + 插口 + 钩子      ▲ 过程事件 + 最终结果
   ▼                           │
内核（run_steps）──────────────┘

Runtime ── 草稿（到提交点）──► 提交口 ──► 流水 + 受影响的视图（同一事务）
```

- **ARC-01** The dependency direction MUST be exactly one: upper layers → Runtime → kernel. The kernel MUST NOT reference Runtime, any upper layer or any storage.
- **ARC-02** Drafts of an ordinary Run are written through the Store's Run commit port. Admission, intake, compaction, delivery, stop, archive and history operations use their own Store transaction ports. Journal SQL is the responsibility of the registered database implementation; the kernel and the Runtime use only the ports.
- **ARC-03** Within the scope of agent facts, the only things not entering the journal and stored in separate tables are: the inbox; the three facilities lease, cross-agent delivery and background process; and the archive block. All other agent persistent state MUST be computable from the journal. Product authentication, admin authentication, endpoint bindings and current connections belong to integration facts; none of these belong to agent facts or the device directory, and are managed by the integration layer's registration in DB-03 and the table list. The engine allocates or stores no deployment identity.
- **ARC-04** Run state, open-step recovery and closed history are carried by the journal and its committed views. Actions pending delivery and active processes use the facilities registered in the table list. Building a separate run-state table, activity snapshot table, external-action history or delivery-history ledger is forbidden.
- **ARC-05** Before adding a path that writes the journal or a view, it MUST first be registered in the module registry; the gate checks by the registry which module owns which tables and which files have the right to write.

## Tables

> 本节的 `<!-- engine-tables -->` 标记块为机器契约值（`semantic/checks/database-tables.mjs` 读取它），在表清单契约迁入 `contracts/database-tables.json` 之前保持中文。块上方的说明与块下方的约束正文是英文权威。

Each of the three databases' `schema.sql` defines columns, indexes and constraints. The list below registers the physical tables and their responsibilities.

<!-- engine-tables:begin -->
| 表 | 适用库 | 类别 | 作用 |
|---|---|---|---|
| `engine_schema` | PostgreSQL、MySQL | 结构版本 | 仅记录引擎建库结构版本，不记录流水格式或部署身份 |
| `journal` | 三库 | 事实 | 保存执行事实和提交坐标 |
| `view_context` | 三库 | 视图 | 模型上下文条目 |
| `view_timeline` | 三库 | 视图 | 消息时间线条目 |
| `view_agent` | 三库 | 视图 | 每代理一行，保存已提交配置、状态、调度位置及版本。子代理在该行记录主代理编号。MySQL 在 `step_recovery` 中随状态保存小型步骤恢复资料 |
| `view_tool_state` | 三库 | 视图 | 每个工具源的最新工具状态 |
| `view_run_step` | 三库 | 视图 | 当前开放步和最近已关闭步的恢复资料。MySQL 在 `step_recovery` 为空时使用本表，两处只存一份。包含审批冻结资料或超过 32 KiB 的步骤使用本表，步骤结束时重新选择存放位置 |
| `view_compaction_input` | 三库 | 视图 | 压缩输入来源 |
| `view_subagent_detail_source` | 三库 | 视图 | 子代理已提交详情的来源材料（模型输出字段按产出步 CF-30 脱敏口径写入） |
| `view_review_input` | 三库 | 视图 | 审查输入来源 |
| `view_input_result` | 三库 | 视图 | 按输入请求编号查已读入或拒绝结果 |
| `view_process_directory` | 三库 | 视图 | 进程目录的公开状态和按原启动身份定位日志所需的字段 |
| `run_source_identity` | 三库 | 提交索引 | 定位事实来源键及其提交批次 |
| `run_identity` | 三库 | 提交索引 | 已使用的 Run 编号，回退隐藏 Run 后仍保留原编号 |
| `hook_boundary_position` | 三库 | 提交索引 | 最近输入和压缩的已提交位置 |
| `compaction_receipt` | 三库 | 提交索引 | 原压缩提交的结果摘要和确认坐标 |
| `completed_tool_call_identity` | SQLite | 提交索引 | 已结案工具调用的身份 |
| `tool_result_identity` | PostgreSQL、MySQL | 提交索引 | 已结案工具调用的身份 |
| `inbox` | 三库 | 输入 | 尚未读入的消息，读入或撤回时移除。SQLite 在行内保存首次入箱时间 |
| `inbox_receipt` | PostgreSQL、MySQL | 输入 | 按 `arrival` 保存收件箱行首次入箱时间，与原行同生命周期 |
| `lease` | 三库 | 运行设施 | 每代理的执行权与到期时间 |
| `delivery_outbox` | 三库 | 运行设施 | 待生效的跨代理投递及重试与认领信息 |
| `delivery_order` | MySQL | 运行设施 | 按会话选用 32 个计数器之一，与投递插入同事务分配提交可见的队列位置。每轮扫描一次读取全部计数器，各自限定本轮范围 |
| `background_process` | 三库 | 运行设施 | 保存活动后台进程的登记和执行身份，结案后从活动登记移除 |
| `archive_block` | 三库 | 归档 | 保存每个归档代理的流水压缩包，清除后保留清除记号（AR-04、AR-05） |
| `products` | 三库 | 接入 | 产品编号、公钥、状态与版本（DI-02..DI-04） |
| `product_rotation_receipts` | 三库 | 接入 | 按产品编号和请求编号保存普通轮换的非秘密回执，与公钥及版本更新同事务提交；重放仅返回原回执，不交付私钥 |
| `device_endpoint_bindings` | 三库 | 接入 | 端点与产品设备的稳定绑定（DE-02、DE-03） |
| `device_endpoint_connections` | 三库 | 接入 | 端点当前连接代次、路由与认证状态（DE-03..DE-06） |
| `admin_account` | 三库 | 接入 | 管理账号、口令验证材料、认证版本及登录限流 |
| `admin_session` | 三库 | 接入 | 管理会话和 CSRF 摘要与有效期 |
| `admin_prelogin` | 三库 | 接入 | 登录前令牌摘要与有效期 |
| `admin_request` | 三库 | 接入 | 管理请求的身份、非秘密意图指纹、结果及幂等回执 |
| `admin_audit` | 三库 | 接入 | 管理操作的非秘密审计事件 |
<!-- engine-tables:end -->

- **DB-01** Before adding a table, this section MUST be revised first; a separate table MUST NOT be built for run state, activity snapshots, a unified delivery ledger, subagents or scheduling, and a separate table for sequence counting (J-03), folding progress (V-15), session archive state (AR-03) or journal format version MUST NOT be built either. This section registers the table names, applicability and responsibilities of the three databases.
- **DB-02** A fold failure fails the whole commit transaction; no separate failure-record table is set up.
- **DB-04** Each of the three databases' `schema.sql` is a complete database-creation baseline, with the schema version starting from v1 (SQLite uses `user_version`), unrelated to the J-02 journal format. A normal startup only initialises an empty database or verifies the current one; a non-empty unknown database, a version mismatch or a missing required object MUST be rejected, filling in no tables and upgrading nothing. Every structural change syncs the complete baseline and the continuous per-version incremental SQL. A standalone deployment has operations stop all nodes and, after a backup, explicitly run `anywhere-engine db upgrade --config <deployment file>`; `db status` checks the version. PostgreSQL uses transactions; MySQL's table-creation operations commit separately, and after a failure it stays down and operations restore from the backup. Embedded SQLite has the host organise upgrades per SDK spec RT-10.
- **DB-03** The integration layer and the device side each own their own facts. Integration-layer tables are registered in this section's table list; the device side's PIDs and logs are owned by the device. Product authentication follows the product ids, public keys, status and versions of DI-02..DI-04. The engine allocates or stores no deployment identity. The three databases, through the same Store port implementation, implement unique endpoint binding, atomic connection replacement and generation-conditional updates, obeying DE-02..DE-06. Integration tables MUST NOT serve as agent journal, device definition directory, execution ledger or device request-result cache.

## Reuse and implementation constraints

1. This spec describes the target form; the differences from and migration path for the existing engine code are a separate design, not in this spec.
2. Transactions, unique constraints and ordering are guaranteed by native database capabilities; no self-built locks or sequence service.
3. The kernel depends only on the standard library (K-01); asynchronous concurrency uses standard-library capabilities.
4. No new dependencies.
5. Minimal custom implementation: the commit port, the fold-function registry, the type registry, the "incremental ≡ recomputed" test helper.

## Machine-readable files

| File | Content |
|---|---|
| [`contracts/journal-types.json`](./contracts/journal-types.json) | Type registry: the common fields of rows; each of the 21 types' group, level, owning scope, commit timing, write right, pairing, content fields and related constraints |
| [`contracts/invariants.json`](./contracts/invariants.json) | Invariant list: each constraint's owning module, check method (test / gate / registry / manual) and status; the constraint text lives only in this spec's chapters |
| [`../../checks/journal-types.mjs`](../../checks/journal-types.mjs) | Consistency check of the type registry: the registry is self-consistent; this spec's type catalogue, C-03 and C-09 agree with the registry; the ids the registry references are all defined; the type names written in this spec are all in the registry |

- When changing this spec's type catalogue or constraint ids, the registry and the list MUST be synced and the check script made to pass.

## Acceptance criteria

1. Every constraint id corresponds to a test, gate or type-registry entry; a constraint without one MUST state the reason.
2. The type registry covers the group, level, commit timing, pairing rules and content format of the 21 types, consistent with the "Journal types" chapter of this spec.
3. Every view has an "incremental ≡ recomputed" test, covering rewind, compaction, fork and background-injection scenarios.

## Candidate deliverables

| Result | Depends on |
|---|---|
| Commit port and journal table (with source keys, transactions, the view incremental-update framework) | Type registry |
| Committed views and fold functions (with two-column coordinates, rewind calibration, the "incremental ≡ recomputed" test) | Commit port |
| Kernel main loop (`run_steps`, ending gate, grouped tool execution) | None |
| Runtime (preparation, sockets, drafts, tool-source extension points, overflow handling) | Kernel, commit port |
| Blocking module and wake/advance (`open` / `resolve`, the W-02 decision, patrol) | Commit port, views, lease |
| Inbox (write, intake, withdrawal, archive packing) | Commit port |
| Cross-agent delivery and subagents (creation, returning results, stopping subagents) | Commit port, inbox |

## Key trade-offs

- **The fewer tables the better**: chosen — no tables for subagents and scheduling; all state is derived from the journal and the views; cross-agent actions are handed to cross-agent delivery. External notification stores no separate progress: it does not guarantee delivery, and whether the other party received is not a fact the engine needs to keep. Rejected: one table each for run state, activity snapshots, delivery ledger, subagents and scheduling — every extra table is one more state to keep consistent with the journal, recovery and takeover have to stitch them together, and one table written wrong makes the result inconsistent; also once rejected: a separate notification-progress table for "whether the other party received" — the moment the receiver goes offline, the progress can never catch up with the journal.
- **Session titles do not enter the engine**: chosen — a session title is a product-layer concept; the engine neither stores nor generates it; when the UI wants to show "what it was last doing" it uses the run title (IB-11, V-05), which is the title of the message that woke this run, not a session title. Rejected: the engine storing a title for each session (a separate table, or a new journal type for renaming); also rejected: the engine itself calling the model to name the session — whether and how to name is the product's choice, and the product can call the model itself after reading history. The same for subagents: the dispatch task's title is an argument of the dispatch call, already in the main agent's journal, and the engine stores no separate copy (which is why SA-09 and SA-10 were abolished). A subagent's template name (template) and display name (label) are not titles: template locates the configuration template and is written into the subagent's `session.created` at dispatch; label is delivered with the configuration as a whole (CF-11). The agent name (name) is the name given to this subagent at dispatch, fixed with the creation fact (BL-30).

## Glossary

### Terms coined here

| Term | Definition | Used for |
|---|---|---|
| session | One main agent plus all the subagents it has dispatched, sharing the session id | The unit of archive and fork |
| agent | An executor in a session, with its own journal, execution right, inbox and state | The unit of advancing, views and lease |
| out-of-band notification | A signal telling an external URL after a row commits successfully; neither delivery nor order is guaranteed | Tracking and triggering; reliable state is in the timeline |
| invariant list | A machine-readable list of constraint ids, recording the owning module, check method and status | Tracking whether each constraint has a test or gate |
