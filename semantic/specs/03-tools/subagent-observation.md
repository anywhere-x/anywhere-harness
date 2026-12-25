---
title: Subagent observation: overview, summary, work record and single-item expansion
artifact: design
carrier: markdown
---

# Subagent observation

English | [中文](subagent-observation.zh.md)

## Problems and goals

The main agent needs first to know which executors there are, then to judge where exactly the work has got to, and finally to check the evidence. A list carrying the complete progress would take up context again and again, while a summary alone cannot check the process in a long task. This chapter fixes the division of labour between the two viewing tools: `ListSubagents` gives a short overview, and `SubagentStatus` reads layer by layer as `summary`, `history` and `item`. The behaviour of dispatch, result return and `WaitMailbox` is still defined by the orchestration tools chapter.

## Overview and summary

- **BL-23** `ListSubagents` MUST give only identity, definition name, agent name, template display name, dispatch call id, current status, suspension and wait category, currently effective model (product model identity `id`, model name `name`, thinking level, default `null`; excluding protocol, address, key and request parameters), most recent run id and title, most recent outcome and stop reason, and the latest work preview with its record id. A dispatched identity not yet registered has no effective model yet, and the field is `null`. After a follow-up re-selects or inherits, this field is updated with the subagent's latest committed effective configuration, so that the main agent can decide by it which subagent to reuse. The latest work MUST be selected by the declared last-update sequence number, and the initial creation order of the tool card MUST NOT be taken as the last activity order; the time of occurrence MUST read the time of the corresponding producing row, and MUST NOT be replaced by the query time. The last three rounds, the complete to-do or tool results MUST NOT be attached. The list is sorted by stable subagent id; the cursor fixes the caller, the session, the id upper bound and the last id of the previous page, and a status change MUST NOT make an existing identity repeat or be missed. The in-page status comes from the same read-only snapshot; a newly dispatched identity can be discovered when the first page is read again, and a cross-page membership snapshot is not promised. Quantities, text and the overall response budget are taken solely from the machine contract.
- **BL-24** `SubagentStatus` MUST return `summary` by default: current status, the actually selected `run_id`, that run's information, the most recent three work steps, the latest report, and an explicit omission declaration (the current Todo count and priority items have been removed with the to-do tool). Omitting `run_id` MUST select the most recent run and echo it; an explicit id that does not exist MUST be rejected, and another round MUST NOT be fetched instead. The recent work reads only the committed public notes and tool names of that round, the declared outcome and the explicit intent, excluding arbitrary arguments, result bodies or thinking; each carries an expandable `item_id`. The current status and the historical run information are separated; idle MUST NOT be interpreted as success, and a long time without output MUST NOT be interpreted as stuck.

## Work record and single-item expansion

- **BL-25** `view=history` MUST page from old to new by the timeline coordinates of the selected run, returning task input, public work notes, tool calls and declared outcomes, machine messages and run cards; inherited background MUST NOT pass itself off as this round's work. The response MUST give `run_id`, run information, the previous run id, `next_cursor`, `has_more` and record previews, each keeping `item_id`, kind, step number and coordinates. The cursor MUST fix the session, caller, subagent, run and coordinate upper bound, and MUST NOT switch to reading another run because of a follow-up; when a card within the range is updated, rewound or rebuilt it MUST report `cursor_expired`, and MUST NOT stitch together different versions. Entries newly appended outside the upper bound are left for a new round of reading.
- **BL-26** `view=item` MUST require `item_id` and do a point query by the unique record identity, without requiring the main agent to guess the body or rescan the whole round. It returns JSON text segments of the safe structured content, the record version, the total character count, the current character position, `next_cursor` and `has_more`; long messages, parameter and result records MUST be readable to the end. `has_more` only declares whether the safe record has a next segment, and MUST NOT pass itself off as the completeness of the original tool data source; `source_content` MUST keep the full-text offload file reference, the save failure or the Read byte range explicitly declared by the producer, and ordinary retained text only declares recorded. A full-text file is read through ordinary device authorisation; the viewing tool MUST NOT automatically open the file or add device permissions for the main agent. The cursor fixes the identity, run, record version and safe content digest; a change MUST be explicitly invalidated, and MUST NOT continue at the same position with a new body. The text position is counted in Unicode code points; a single segment may be incomplete JSON, and all segments joined together are one JSON object.

## Permission, content and read boundary

- **BL-27** The two tools MUST only allow the main agent to read subagents in this session whose parent identity is confirmed to be itself; the check happens before approval and dispatch, and is checked again when the read executes. A dispatched identity not yet created MUST be readable, the summary returns dispatched and an empty record, and an explicitly named run or record that does not exist is still rejected. Cross-session, peer, the main agent itself and fork-inherited references MUST NOT obtain permission by id. Reads MUST NOT wake the target, consume the inbox, write the target's state or start a model; a source body is only data, not a permission or state declaration.
- **BL-28** Detailed reads MUST project from the fields the timeline explicitly allows; the list, progress, history and single-item detail obtain from the same authorised snapshot the committed tool card projection of V-13 and the committed detail source (`view_subagent_detail_source`), then go through the whitelist, redaction, sorted JSON, summary and cursor paging. When a commit and a history rebuild write `view_subagent_detail_source`, the model output fields in it (model body, tool proposed arguments, hook rewritten arguments, the approval frozen action triple and so on) execute the foundation CF-30 redaction rule of the effective configuration of the step that produced that row (same source as `view_timeline` and satisfying V-03 rebuild equivalence). Internal source coordinates and device full text stay within the corresponding authorisation boundary. When the projection is missing, or the summary or ownership is damaged, `storage_corrupted` is returned. When the list and detail tools meet an unrecognisable historical format, they return `history_format_unsupported`, stating only which records cannot be read, without describing the internal storage. Tool details include only public names, call ids, arguments, declared outcomes, public result text, safe notes of approvals and waits, and the full text and read range declarations explicitly allowed by BL-26; other reminders, configuration, tool state updates, device resolution facts, identity credentials, message metadata, vendor continuation data, attachment bytes or private thinking MUST NOT be passed through. Credential fields in arguments and results and text credentials MUST be redacted first, then previewed or segmented; an unknown kind MUST NOT be passed through automatically. The summary continues to use a narrower content whitelist. Database queries MUST be identity point queries or be limited within SQL by run, coordinates and row count; the list and detail read committed views per V-26. The paging range is limited by the database query. Input fields, closed error codes and the budget are taken solely from `contracts/subagent-progress.json`.
- **BL-29** The main agent's built-in prompt, tool descriptions and argument descriptions MUST clearly distinguish first read, continued read and single-item expansion, and give executable minimal argument examples: the summary needs only `agent_id`, a first history read needs only `agent_id` and `view=history`, and a single-item expansion additionally needs an existing `item_id`. Inapplicable fields MUST be omitted; `cursor` uses only a non-empty `next_cursor` returned by the same tool and the same view, and `run_id` uses only a really returned run id; a dot, dummy, latest, an empty string, null and the like MUST NOT serve as unfilled. Errors MUST keep the denial conclusion and give corrective steps executable for that view, stating which fields should be omitted; an illegal placeholder value MUST NOT be converted into a default query, consume the target state or bypass cursor validation. The sole source of error-correction guidance is the machine contract `usage_hints`.

## 异常和边界场景

> 本表为机器契约值（场景的 `edge:` 字段引用它），在 edge 契约迁入 `contracts/` 之前保持中文。表上方的章节与下方各节的正文是英文权威。

| 场景 | 结果 | 约束 |
|---|---|---|
| 列表翻页期间子代理状态改变 | 已有身份按固定编号继续，不重复、不因状态排序漏读 | BL-23 |
| 续发改选后读取子代理列表 | 该子代理的模型显示新选择，其他子代理不变；尚未创建的身份模型为空 | BL-23 |
| 子代理被续发另一项任务 | 旧游标仍固定原执行，不混入新执行 | BL-24、BL-25 |
| 工作记录超过一页，工具结果超过一段 | 记录分页和正文分段均能读取到底，明确还有没有内容 | BL-25、BL-26 |
| 翻页期间上界内工具卡被更新 | 明确 cursor_expired，重新开始读取 | BL-25、BL-26 |
| 查询已派遣尚未创建的子代理 | 列表与摘要均声明 dispatched，不把窗口误报成不存在 | BL-27 |
| 输入非法、跨身份游标、凭证和私有思考混入记录 | 非法输入拒绝，越权拒绝，内容仅返回白名单和脱敏文本 | BL-27、BL-28 |
| 模型为首次读取填满占位参数并在报错后重试 | 拒绝并说明最小合法参数与应省略字段，改正后可读取；提示词示例与实际契约一致 | BL-29 |

## System boundary and reuse

Status belongs to `view_agent`, the work record belongs to `view_timeline`, and Todo belongs to the existing tool state. The two tools only project these facts, build no second progress table, add no journal type, and touch no live half-finished work. The SQL read limits are provided jointly by the SQLite and PostgreSQL store ports, body safety handling and cursors use the standard library, and no dependency is added. The existing product timeline interface still follows its service interface contract; this chapter does not change the product conversation observation protocol.

## Key trade-offs

- The overview does not reuse the complete summary: each subagent carries only one latest work preview, and details are read on demand, avoiding duplicate context.
- Two tools, three detail levels: no separate history tool is added; the view in the arguments explicitly declares the read wanted, and intent is not guessed from combinations of missing arguments.
- A bounded range rather than a saved cross-call database snapshot: the run and coordinate upper bound are fixed, and a change is explicitly invalidated; no snapshot table and no background cleanup task are added.
- Details reuse the whitelisted fields of the public timeline: the raw journal is not exposed directly, and private thinking is not treated as work evidence; unknown fields do not automatically gain read permission.

## Acceptance criteria

The list is short and can be paged through; the summary can locate the work record; run records and single long items can be read completely; a follow-up does not mix rounds; a concurrent modification is explicitly invalidated; authorisation, redaction, the dispatch window and read-only queries all have automatic scenarios; the SQLite and PostgreSQL port semantics are consistent. The final verification is completed in the repository's `test:env`, `check`, `test` order, and it is checked that the affected area of this change has no blockers.

## Glossary

| Term | Meaning |
|---|---|
| work record | The tasks, notes, calls and outcomes a subagent's run leaves on the public timeline |
| record id | `item_id`, directly referencing the entry_key declared by the timeline producer |
| read range | The run, coordinate upper bound and version premise fixed by the cursor |
| body segmentation | Safe JSON text segmented by Unicode code points, joined in order to restore the complete content |
