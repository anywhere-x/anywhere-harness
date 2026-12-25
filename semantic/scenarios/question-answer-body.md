---
id: question-answer-body
title: Two questions and two answers of a product tool: a question hangs with no deadline, and an answer with a body is the tool result directly
proves: [A-08, TL-10, D-05]
edge: [地基：工具等待（产品工具的提问等）挂起, 地基：产品答复时给了正文, 工具与权限：`anywhere-v2` 的服务器返回 `suspended` 却没给合法 block, 工具与权限：纯 MCP 服务器在结果里带了 `_meta`, 工具与权限：服务器声明了引擎不认识的协议版本（如 `anywhere-v3`）]
---


# Two questions and two answers of a product tool: a question hangs with no deadline, and an answer with a body is the tool result directly

English | [中文](question-answer-body.zh.md)

## Given

Reproduce with a real engine process plus a scripted model service. The main agent `m` calls the product tool `ask_user_question` to ask the user a question.

## When

1. The product tool's question suspends the agent: this is a "tool wait", the deadline in the pending-block view is empty, and it is ended only by the answer entry or a stop (A-05, A-08) — it takes no part in the timeout patrol.
2. The product gives a body when answering: this step resumes, and the content of `tool.ended` is that body (the answer is the tool result, and no separate user message is generated) (A-08, TL-10).
3. A second answer to the same block: it is accepted idempotently and produces no second result (D-05).
4. The product side returns suspended with a legitimate kind/payload per `anywhere-v2`: the engine generates an id and registers the wait. A missing legitimate block structure is handled as an error (TL-10).
5. A pure MCP server that does not take part in the convention carries `_meta` in its result: the engine acts as if it saw nothing, handling it as pure MCP and not re-judging on that basis (TL-10).
6. The server declares a protocol version the engine does not know (such as `anywhere-v3`): it is handled as unknown, guessing no new semantics (TL-10).

## Then

- The question's wait has no deadline and can be wound down by a stop (A-08).
- The answer body becomes the tool result as-is, and the answer is not a second user message (A-08, TL-10).
- On the timeline this call has only one tool card: after the answer, the card keeps at once the form the product declared at question time, this answer and the tool result.
- A repeated answer produces no second result (D-05).
- Shapes outside the convention (a missing block id, a smuggled `_meta`, an unfamiliar version) are all rejected or ignored by explicit rules, never entering a "half-understood" state (TL-10).

## Glossary

- **Product tool**: a tool provided by the product backend and exposed to the engine through an MCP server.
- **Tool wait**: a block ended by an external answer; distinct from a wait that has a deadline.
