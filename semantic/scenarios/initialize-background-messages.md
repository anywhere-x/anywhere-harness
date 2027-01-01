---
id: initialize-background-messages
title: The product exports the current context and injects background into a new main agent only with the creation row
proves: [F-09, F-04, T-03, SK-01, SV-14]
edge: [地基：产品用当前上下文数组初始化新主代理并重试恢复, 地基：产品提交非法背景或不完整工具调用结果, 服务接口：产品导出当前背景后初始化新会话]
---

English | [中文](initialize-background-messages.zh.md)

## Given

The product already owns a session, and the current effective context contains a summary, user messages, assistant body text, an assistant message with several calls and their complete tool results, fact reminders and environment reminders. There are also an unfinished tool batch, source-device attachments and private-reasoning continuation information. The inbox has unread messages besides.

## When

1. The product reads the current context, obtaining the background message array and the read revision; it reads repeatedly, and observes the original session's unread messages and journal.
2. The product uses the array directly as the new session's initialisation background; before sending the first task it reads the new agent's state, background, timeline and journal, then retries with the same request and retries with a changed background.
3. The product sends the first task to the new agent, checking the ordered messages the model actually sees, whether historical tools are executed again, and where the new configuration and permissions come from.
4. Rebuild the views for the new session, archive-restore and reopen the store; verify that a long background is handled by ordinary compaction in the first round; read the existing background again when there is no configuration.
5. The product submits an omitted, a null and an empty-array background, and backgrounds with illegal roles, fields, non-JSON values, and missing, duplicated or orphaned tool calls, respectively.
6. Create from simple messages and from a source reference. Include a mid-run user message and an unfinished call. Retry after the source advances and try a source owned by another product.

## Then

- Simple tool messages are text. Native inheritance and explicit export retain the same tool declarations, real results and text. Source intake timing is omitted. Retries retain the first copy and cross-product reads are rejected.
- The export and the read revision come from the same snapshot, excluding unread messages and live work-in-progress; they change no source journal and trigger no intake or run.
- The background keeps body text, roles, tool calls and the results already present, fact reminders and summaries; structured system slots, environment reminders and old boundaries do not enter the background. Export with each policy. Default complete adds an unknown result exactly once and omit drops only unclosed calls. Both can seed a session directly. Preserve keeps unclosed calls and their incomplete import is rejected. Private-reasoning continuation is not published, assistant thinking is cleared, and source summary coordinates are cleared; a non-empty array has exactly one deterministic background boundary at its end, and repeated reads do not accumulate boundaries.
- The new session has only the one normal agent-creation journal row, with the background expanded in it entry by entry; the inbox is empty, with no input card, historical tool card, model call or run journal. Tools in the background are background only, and are not executed again and set up no approval, subagent or background-process state.
- The same creation request with an equivalent background returns already exists and appends no background; a changed background or target agent is rejected. Omitted, null and the empty array are equivalent; an illegal background is rejected before any creation, leaving no partial session.
- The first task sits after the background, and the new system prompt, model, permissions and device come from the new request's configuration. Attachments and full text are still the original references; no file is copied and no device permission inherited.
- The background survives rebuilding, archive restore and reopening; the background can be exported without a configuration, and a long background uses the existing compaction mechanism and adds no background journal rows.

## Glossary

- **Background message array**: the `background_messages` shared by the product read and initialisation interfaces; it serves only as the new agent's context and does not represent the new session's run history.
