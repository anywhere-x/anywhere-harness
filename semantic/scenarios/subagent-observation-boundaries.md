---
id: subagent-observation-boundaries
title: Observation restricts identity and public content, and is explicitly invalidated after a record changes
proves: [BL-21, BL-25, BL-26, BL-27, BL-28]
edge: [工具与权限：翻页期间上界内工具卡被更新, 工具与权限：查询已派遣尚未创建的子代理, 工具与权限：输入非法、跨身份游标、凭证和私有思考混入记录]
---

English | [中文](subagent-observation-boundaries.zh.md)

## Given

The subagent records contain tool arguments, public results, credentials and private thinking; one subagent has just been dispatched and not yet created, and there is also an identity that does not belong to the current main agent.

## When

1. The main agent reads the list and summary of subagents it has dispatched, and tries to read other identities as well as illegal runs, records and cursors.
2. The main agent pages through the work record and a long body; during paging an existing tool card produces a new outcome.
3. An unsupported historical format is met in the list read and in the detail read respectively.
4. The main agent expands a record containing arguments and a tool result, and checks the target's status, journal and inbox before and after the read.

## Then

- A dispatched identity is readable and declares dispatched, not misreported as non-existent; an identity in the same session that is not its own, itself and a cross-identity cursor are all rejected.
- A non-existent run and record are explicitly rejected, without fetching another task instead; illegal arguments and a mismatched cursor trigger no action on the target.
- After a record within the range is updated or a single body changes, the cursor is explicitly expired and needs a fresh read, without silently stitching different versions.
- Only the allowed public fields are returned; credentials in arguments and results are redacted first, and private thinking, configuration, device resolution facts and internal state do not enter the response.
- When a historical format is unsupported, both tools return `history_format_unsupported`, and the error explanation contains no internal storage terms.
- The query is read-only; the target's journal, status and inbox stay the same, no model is started and the target is not woken; the number of entries read and the body size are bounded.

## Glossary

- **Cursor expired** means the version premise of the original read no longer holds, explicitly requiring a read from the start.
