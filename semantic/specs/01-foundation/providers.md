# Model provider protocols

English | [中文](providers.zh.md)

This chapter belongs to the [foundation spec](./README.md). For how constraints are written and numbered, see the spec overview.

## The three defined protocols

The model port (the kernel's `ModelPort` trait, `packages/engine/crates/engine-core/src/api.rs`) knows only one call shape: one streaming call hands over verbatim chunks and a terminal chunk,
with failures classified into the three kinds of DC-03. Protocol differences (routing, authentication headers, the shape of the event stream, field names) are all confined to
the adapters — a provider's role names and streaming fields MUST NOT appear in kernel messages (M-02), and what the kernel and the journal see
is always the same AssistantMessage (M-05).

- **PV-01** A provider protocol is an implementation detail: kernel messages, the journal and the ordinary conversation views interpret no protocol-specific semantics; the unified transport record and the continuation payload may carry opaque extension data, with header names and native payloads as values inside them, not as kernel branches; the model context's debug request shows the current protocol input as-is per SV-01, and source ids and display metadata MUST NOT be sent to the model;
  when the protocol changes within one run, ordinary message semantics stay identical except for the `model` name and the usage numbers, and explicitly registered opaque payloads may differ — protocol differences
  can appear only in the adapter's request construction and response parsing. The values of `model.provider` are a closed set (protocol name to implementation is registered in one place only: `ModelProtocol` and its `from_name`, in `packages/engine/crates/engine-runtime/src/model_http/mod.rs`):
  `openai-chat` (OpenAI-compatible Chat Completions), `anthropic-messages` (Anthropic
  Messages), `openai-responses` (OpenAI Responses); an unknown kind is rejected when the configuration is loaded
  (CF-13), not silently used as `openai-chat`.
- **PV-02** An adapter implements an HTTP client for each protocol per its public specification: OpenAI Chat uses
  `POST {base_url}/chat/completions` (`Authorization: Bearer`); Anthropic Messages uses
  `POST {base_url}/messages` (`x-api-key` and `anthropic-version` headers; the base_url convention already includes
  the version prefix, for example `https://api.anthropic.com/v1`), with the SSE event stream
  `message_start / content_block_start / content_block_delta / content_block_stop /
  message_delta / message_stop`; OpenAI Responses uses `POST {base_url}/responses`
  (`Authorization: Bearer`; the base_url convention as above), with the event stream `response.output_text.delta` and other `response.*`
  events. One adapter delivers only one request per `call`. An idle connection is kept for at most 4 seconds (PV-12).
  A failure after the request has been written out or after a response has been seen is not resent inside the adapter — retry is in the model socket (R-02).
- **PV-03** Each adapter uniformly hands over four things: verbatim chunks (text deltas, reasoning deltas, tool-call deltas,
  for live output R-09), tool calls (with a stable call id and the parsed argument object), reasoning content
  (the provider's reasoning deltas pooled into AssistantMessage.reasoning), and usage (mapped to the five
  token counts of Usage, including cache hits and cache writes). At the end of the stream it hands over a terminal chunk carrying the complete AssistantMessage;
  delta accumulation is done by the provider common layer (StreamAccumulator), and the kernel does not assemble from deltas. The working model's `supports_custom_tools` is an optional boolean, default `true`, effective only for Responses. Nothing is inferred from vendor, model name or error; the field only controls the engine and is not sent to the provider as a request argument. When it is off, no custom tools are declared, and past custom calls and results are represented, on the way out only, as ordinary function calls and results paired, keeping the original ids and inputs, without rewriting the journal. Responses' `apply_patch` is declared with `type=custom` and Lark syntax. Tool declaration, streaming call, approval, execution, journal and history replay uniformly use `apply_patch`, with the original call id unchanged. A `custom_tool_call`'s `input` is the patch's original text, a delta does not trigger execution, and the result is returned through a `custom_tool_call_output` with the same id. When custom tools are supported, history replay keeps the input type. When a function tool's arguments cannot be decoded into a JSON object, the adapter MUST keep the call id and the tool name, declare the decode error in `argument_error`, and MUST NOT treat the original text as tool arguments. The tool socket hands back a correction prompt per TL-31. The `argument_error` is saved with the source call's journal for the original step's takeover use; when porting background, the call and result body are kept and this execution metadata is removed.
  When Responses lacks the terminal event for the whole response, it is closed out from the existing output only if HTTP ended normally at a complete event boundary, the final output event is `response.output_item.done`, every output item seen is individually declared complete, and there is a non-empty body or a complete tool call. A tool-completion event MUST carry the call id, the tool name and the complete argument string, and its arguments are still checked under this constraint. When usage is missing it stays unknown. While an unfinished output item remains or only deltas were received, it retries as a missing terminal event. An error terminal event already received and an HTTP read failure are still handled per PV-05.
- **PV-04** Role mapping lives only in the adapter (where M-02 lands): the kernel messages' six roles map to each protocol's
  wire roles, with the mapping table defined in one place and MUST NOT be scattered; a tool-result message carries its corresponding call id as the protocol requires.
  A standalone `system-reminder` message has only one wire position: the user slot, staying at the place in the conversation where it arrived — the same in all three
  protocols. Moving it into the system slot would make "a subagent result that arrived at step three" read like an instruction present from the start, and would also
  change the system slot once per arrival (the provider-cached prefix); this is the ruling of Q-0036. Its **body**
  is not sent verbatim either: it always first passes through M-07's reminder tag
  (`<system-reminder kind="…" title="…">body</system-reminder>`, constructed in one place by the kernel message contract's
  `reminder_text`, with the provider common layer's `reminder_wire_text` taking its kind and
  title) — so subagent results, background-process outcomes and step-boundary injections are not taken by the model as something the user said.
  User body text and tool-result body text are wrapped, per M-09, in user and tool-result respectively and sent as-is. Tool images carried in the protocol's user slot also use tool-result. Engine-appended reminders are read from a separate field; the body is not scanned.
  `summary-info` follows the same position rule: also the user slot, staying at the place in the conversation where it arrived (M-08) —
  a summary is a marker that "this stretch of history has been compacted", not a system instruction present from the start.
  A Provider MUST declare the original source when generating native entries; tool-result text and the split-out image messages keep the same tool-result ownership even when they use different protocol roles. The debug read surface MUST NOT re-scan entries to guess the source.
- **PV-05** Failure classification (DC-03) is declared by the adapter per protocol: HTTP 429/5xx/timeouts/connection failures are retryable
  (5xx means all `500 <= status < 600`, including non-standard extension statuses; the three protocols share this classification)
  (a 429's `Retry-After` header is converted to a suggested wait in seconds); a too-long context is identified by the protocol's error identifier
  (OpenAI family 400 with an error body indicating context, Anthropic's `prompt is too long` /
  HTTP 400 with `error.type` of `invalid_request_error` and a body indicating length), classified as
  `context_overflow`; 401/403 and unrecognised failures are classified `fatal`, likewise retried under R-02's budget, without exiting fast. An interrupted read of the response (including an incomplete HTTP read) is classified `retryable`; in-stream errors of the three protocols MUST be classified by the structured error field, and a success terminal chunk MUST NOT be handed over merely because HTTP succeeded or some output already exists. Responses' `server_error` and `rate_limit_exceeded` are classified `retryable`, `context_length_exceeded` as `context_overflow`, and other errors as `fatal`. Classification looks only at the structured fields the protocol declares,
  doing no pattern matching on arbitrary error text (the same-source principle of DC-01).

- **PV-06** The three model protocols MUST append the validated values of `extra_headers` to the actual request headers; features MUST NOT be inferred from the model name, the endpoint or a custom header-name prefix. Content-Type, Accept, Authorization, x-api-key, anthropic-version, X-Session-Id and Host, Content-Length, Connection, Transfer-Encoding, and proxy-control headers are owned by the engine or the transport layer, and extensions MUST NOT override them.

- **PV-07** A Provider MUST hand over the unified event of the declared response headers when the actual HTTP response arrives; error responses also belong to this attempt; it MUST NOT collect undeclared headers, infer features from header names or write storage directly. The model socket takes the sealed transport record of the same `model.call` and its `retries` as the recovery authority; a retry may first use the new value received this time, and no recovery is promised for uncommitted values.

- **PV-08** Responses MUST keep the identity, summary and ciphertext of completed reasoning entries and their order relative to body and tools, handing them to the model socket through the formal general continuation payload; the kernel does not interpret it. The continuation payload is temporary run-time data, kept only in the memory of the execution process holding that agent's execution right, written to no journal, context view, timeline or archive, and not sealed into storage. It is replayed only for assistant messages that are still active within the same session, agent and run, whose body is unmodified and whose source matches; the answer's identity is determined by the stable coordinates (session, agent, journal row number, in-row index) explicitly declared by the commit receipt and the context preparation, the owning run is not inferred from body text, tool ids or time, and the in-memory identity is not serialised. After tool de-duplication the final ids are still used, and Anthropic-native tool blocks MUST be rebuilt by the final call and their count checked; when no valid continuation payload is available, only ordinary body text and tools are replayed, and no unsigned thinking blocks are generated. The payload corresponding to messages folded by compaction is discarded with the active context's pruning; switching source does not replay, and when switching back to the original source a matching payload still kept within the same run can be replayed. It is discarded when the run ends, the process exits, the execution right is lost, or suspension releases the execution right; it is not restored across runs, on reopening the database, or on takeover. Without a matching payload, assembly is as ordinary messages, and Responses MUST NOT carry orphaned native entry ids that depend on missing reasoning; hidden history, half-finished products or ciphertext of a different source MUST NOT be revived. The ordinary, debug and request-projection read surfaces MUST NOT expand continuation payloads. Native reasoning continuation ciphertext is not token-estimated by transport length; the visible summary and the structure estimate are kept and reasoning occupancy is declared unknown; the complete provider usage continues to serve as the context's canonical total, and same-named business fields inside tool arguments and body text are not subject to the ciphertext exclusion.
- **PV-09** A Responses request MUST use `store:false`, merging encrypted-reasoning requests into include, and adding no parallel-tool default. The engine generates client_metadata from the real session and task, and a stable prompt_cache_key from the product scope, session, agent, purpose and effective source; retries and recovery are stable, model.id does not take part, and the product MUST NOT override the automatic identity and cache fields.
- **PV-10** The required/optional semantics of tool arguments MUST follow the schema declared by the tool source. The OpenAI Responses adapter MUST explicitly send `strict:false` for every function tool, so that the server does not normalise optional fields into required ones when the field is undeclared; it MUST NOT rewrite the original schema's `required`, nested objects or `additionalProperties`, and MUST NOT fill omitted fields with `null` or placeholder strings. Chat Completions and Anthropic pass the schema through in their own native tool structures, adding no Responses-specific declaration. Tool calls are still validated by the engine under the original contract, with no new product configuration switch.

- **PV-12** The model HTTP client MUST keep an idle connection for at most 4 seconds, discarding a connection already over 4 seconds old when taken out; the next request within 4 seconds MUST reuse a connection that is still usable. Without this cap the transport library keeps idle connections for 90 seconds, while the Node server closes keep-alive after 5 seconds idle, and common model providers and gateways close later still. The client then sends its next request on that already-closed connection, the request never reaches the peer's handling logic, and the call ends in a connection failure. 4 seconds is shorter than those 5 seconds and also matches the product Node undici's idle cap, so calls within the cap need not redo the TCP and TLS handshake each time. A request that has been completely delivered and whose peer closed before any response MUST NOT be sent again: this failure is the same kind of send error as writing to a closed connection, and resending would hand over the same request twice. Failures before a connection is established, and failures after response headers or a response body have been seen, are still classified per PV-05, with R-02 deciding whether to retry; the adapter MUST NOT resend for this.

- **PV-11** Each model request MUST run its own effective-increment timeout: `model.output_idle_timeout_s` is a positive finite number of seconds, default 180, timed from the moment this request is sent, covering the wait for the first output; only non-empty body, reasoning or actual tool-call deltas reset the timer, and heartbeats, empty deltas, response headers and usage statistics MUST NOT extend it. Connection and network reads are still independently bound by `model.timeout_s`; whichever comes first takes effect. The effective-increment timeout MUST abort this in-flight request and classify it `retryable`, and MUST NOT hand over a truncated answer as success; the retry uses R-02's existing budget and restarts the timer, cancellation propagates immediately and cleans up in-flight resources, leaving no read task accumulated across retries. The main model, subagents, compaction summaries and approval model calls of the three protocols share this semantics.

## 异常和边界场景

> 本表为机器契约值（场景的 `edge:` 字段引用它），在 edge 契约迁入 `contracts/` 之前保持中文。表上方的章节与下方各节的正文是英文权威。

| 场景 | 结果 | 约束 |
|---|---|---|
| 模型仅有心跳或用量而无有效增量 | 首次输出等待和输出中途均按独立期限超时，终止在途请求后依现有预算重试；真实增量续期，停止不重试 | PV-11 |
| 流结束但没有终止事件 | Responses 明确完成的正文或工具调用按规定收口。空流与未完成的输出按可重试失败处理 | PV-03 |
| 协议错误正文里指明上下文超长 | `context_overflow`，Runtime 压缩后重调（R-05） | PV-05 |
| 供应商返回扩展 5xx 状态后恢复 | 全部 500 至 599 都声明可重试，模型插口按同一重试预算处理并记录重试，错误正文和凭证不进入流水 | PV-05 |
| 模型调用出现暂时失败、其他失败或未分类异常 | 按 R-02 的统一预算重试，保留原类别；停止和上下文超长走各自路径 | PV-03、PV-05 |
| 空闲超过 4 秒且服务端已关闭 keep-alive | 下一次请求另开连接并完成；不足 4 秒的下一次请求复用原连接；已经完整送达的请求不得再发 | PV-12 |
| Responses 自定义补丁工具首次声明和多轮重放 | 模型请求、流式预览和执行记录均为 `apply_patch`，原调用编号不变 | PV-03 |
| 工具参数的增量拼接不是合法 JSON | 保留调用身份，声明 `argument_error`，工具插口返回纠正提示 | PV-03、TL-31 |
| `model.provider` 写了未知取值 | 请求配置装载时报错（`INVALID_CONFIG`，点名 `model.provider`），这一步不执行 | PV-01 |
| 同一场景在三种协议下回放 | 普通消息语义一致，统一不透明载荷内容可按实际协议不同 | PV-01 |
| 产品声明固定请求头或移除声明 | 三协议按当前配置发送或停止发送，不影响已有鉴权 | PV-06 |
| 响应头随错误、重试或恢复续传 | 只采集声明项，尝试归属正确且不新增模型调用行 | PV-07 |
| 完整推理跨工具续接、恢复或来源切换 | 同执行内活跃且匹配的完整载荷按顺序回放，公开读面隐藏，工具编号一致；压缩剪枝，执行结束、失权、挂起、重开库或接管后不恢复，普通消息不带孤立原生编号 | PV-08 |
| Responses 身份生成、重试与缓存 | 真实身份与稳定缓存键，产品模型身份不影响调用 | PV-09 |
| Responses 工具有可选字段或嵌套对象 | 请求显式声明非严格模式并保留原 schema，可选字段可省略；运行时仍校验真实调用 | PV-10 |

## Key trade-offs

- **Idle at most 4 seconds, still reused**: shorter than the Node server's 5-second keep-alive, and consistent with the product undici's 4 seconds, avoiding writes to a closed connection. Rejected: no reuse at all — every model call redoes the TCP and TLS handshake, tens to hundreds of milliseconds each time, too much CPU overhead with hundreds of sessions in the cloud. Rejected: keeping the transport library's 90-second default — longer than the server's close time, so the next request fails. Rejected: resending immediately on a send failure — a request already delivered would be handed over twice.

- **The effective increment is timed independently**: a heartbeat on the network only proves the connection is alive, not that the model keeps emitting. Use an independent `output_idle_timeout_s`, configured separately by the product; rejected: only shortening the network read timeout or letting heartbeats extend it, to avoid a request that stays alive without its content growing.

- **Protocol differences are confined to the adapter**: chosen — the port defines only one call shape, and the three adapters each translate. Opaque extensions are saved as a unified payload, and the kernel does not interpret them. Rejected: bringing
  protocol fields (finish_reason's enum, Anthropic's content blocks, Responses'
  output items) into kernel messages — the kernel and the journal would have to follow every provider's evolution, and M-01's closed
  vocabulary would exist in name only.
- **The adapter is a real HTTP client**: requests and SSE parsing are implemented per each protocol's public specification, and mock-model replays the same scenario through the three protocols' endpoints to keep it testable. Rejected: sharing a "generic SSE" abstraction layer and letting each protocol make small changes
  — the three protocols' event models differ in semantics (block structure, event-type enums), and what is shared is only the transport bytes,
  so the abstraction does not pay for itself.
- **A tool's optional fields are kept**: Responses explicitly turns off the provider's strict mode, so that the server does not redefine the tool source's required set. Rejected: making every field required and then accepting null — that would rewrite every tool's public contract and force inapplicable fields to be generated too; real argument validation is still done inside the engine.
- **A too-long context is recognised only by structured fields**: Anthropic's error carries `error.type`; the OpenAI family relies on
  HTTP 400 plus the context identifier in the error body (it provides no machine-readable code). The recognition is written in one place in the adapter,
  not letting "parse arbitrary error text" spread.

## Glossary

### Terms coined here

| Term | Definition | Used for |
|---|---|---|
| idle connection | A socket the pool keeps after one response has been fully read and before the next request begins | Kept at most 4 seconds; the next request within that continues to use it (PV-12) |
| effective-increment timeout | The longest continuous time each request waits for the first or the next actual body, reasoning or tool-call delta; heartbeats, usage and response headers do not extend it | Stopping a call whose connection is alive but whose output has stalled from waiting forever (PV-11) |
| provider protocol | The shape of one model HTTP API (routing, authentication, event stream, field names) | All differences confined to the adapter (PV-01) |
| verbatim chunk | A text/reasoning delta handed over by the provider | Live output (R-09) consumes only it |
| terminal chunk | The chunk carrying the complete AssistantMessage at the end of the stream | The kernel takes only the complete object (PV-03) |
| transport record | The declared response headers a model attempt received, and their sealing ownership | Recovering dynamic headers; undeclared items are not collected (PV-07) |
| continuation payload | Follow-up request data produced by the Provider, carried by the unified continuation field, kept only in the current execution process's memory | Keeping complete reasoning within a run and isolating sources; discarded on ending or releasing the execution right; not interpreted by the kernel (PV-08) |
| response header forwarding | The product declares a source header and a target header; the engine carries the latest effective value forward | Not guessing behaviour from the provider name (CF-25) |
