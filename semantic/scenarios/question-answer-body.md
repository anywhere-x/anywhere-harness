---
id: question-answer-body
title: Two questions and two answers of a product tool - the product's block travels as it declared it, and an answer with a body is the tool result directly
proves: [A-05, A-08, TL-10, D-05]
edge: [地基：工具等待挂起且产品没给截止时间, 地基：工具等待挂起且产品给了截止时间与超时说明, 地基：产品答复时给了正文, 工具与权限：`anywhere-v2` 的服务器返回 `suspended` 却没给合法 block, 工具与权限：纯 MCP 服务器在结果里带了 `_meta`, 工具与权限：服务器声明了引擎不认识的协议版本（如 `anywhere-v3`）, 工具与权限：挂起的 block 声明了 `timeout_result` 却没给 `deadline_at`]
---

# Two questions and two answers of a product tool - the product's block travels as it declared it, and an answer with a body is the tool result directly

English | [中文](question-answer-body.zh.md)

<a id="given"></a>

## Given

Reproduce with a real engine process plus a scripted model service. The main agent `m` calls a product tool that suspends the run: it hands back a `question` block with a form, and says on the block how long it is prepared to wait and what the model should be told if nobody answers in time. A second call hands back the same kind of block and no deadline at all.

## When

1. The first block declares a deadline and a timeout sentence: the engine registers the wait, the pending-block view carries the product's deadline, and the block on the wait card keeps the form as declared (A-05, A-08).
2. The product answers with a body: the step resumes, and the content of `tool.ended` is that body — the answer is the tool result, and no separate user message is generated (A-08, TL-10).
3. A second answer to the same block: accepted idempotently, producing no second result (D-05).
4. The block with no deadline: the pending-block view shows an empty deadline, and the wait is ended only by the answer entry or by a stop; it takes no part in the timeout patrol (A-05, A-08).
5. A block that declares a timeout sentence but no deadline: the call fails as `mcp_invalid_result` and nothing is suspended — with no deadline there is no timeout to describe (TL-10).
6. The product side returns suspended with a legitimate kind/payload per `anywhere-v2`: the engine generates an id and registers the wait. A missing legitimate block structure is handled as an error (TL-10).
7. A pure MCP server that does not take part in the convention carries `_meta` in its result: the engine acts as if it saw nothing, handling it as pure MCP and not re-judging on that basis (TL-10).
8. The server declares a protocol version the engine does not know (such as `anywhere-v3`): it is handled as unknown, guessing no new semantics (TL-10).

## Then

- A wait with a deadline shows that deadline in the pending view; a wait without one shows none and is wound down only by an answer or a stop (A-05, A-08).
- A timeout sentence without a deadline is refused before anything is suspended (TL-10).
- The answer body becomes the tool result as-is, and the answer is not a second user message (A-08, TL-10).
- On the timeline this call has only one tool card: after the answer, the card keeps at once the form the product declared at question time, this answer and the tool result.
- A repeated answer produces no second result (D-05).
- Shapes outside the convention (a missing block id, a smuggled `_meta`, an unfamiliar version, a sentence with no deadline) are all rejected or ignored by explicit rules, never entering a "half-understood" state (TL-10).

## Glossary

- **Product tool**: a tool provided by the product backend and exposed to the engine through an MCP server.
- **Tool wait**: a block ended by an external answer; whether it also has a deadline is decided by the product that suspends it.
