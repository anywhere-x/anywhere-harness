# Error code catalogue

English | [中文](errors.zh.md)

This chapter belongs to the [service interface spec](./README.md). For how constraints are written and numbered, see the spec overview.

## Error code catalogue

The next-generation session entry uses `{"error":{"code":<error code>,"message":<one sentence>,"details":<optional structured information>}}`. The current `/v1/` interface uses `{"error": <error code>, "detail": <one sentence>}`. Error codes are a closed set: every code the implementation raises MUST be in the table below, and every code in the table has an implementation; the machine version is the `x-errors` catalogue of [`contracts/openapi.json`](./contracts/openapi.json), and the two correspond one to one.

HTTP status distinguishes kinds of failure: credential problems use 401 / 403, a wrong request or state uses 400, a path not in the route table uses 404, exceeding an explicit upload limit uses 413, and a temporarily unavailable engine or device uses 503; a storage integrity failure or an unsupported journal format during timeline tool-card hydration uses 500, and returns only the closed error code and a fixed safe explanation. A session or agent not existing is a **problem with the request** (the product got the id wrong), not a server-side exception, so it uses 400 with `SESSION_NOT_FOUND` / `AGENT_NOT_FOUND`, not 404 — 404 means only "there is no such route".

| Error code | HTTP | When it appears | Related constraints |
|---|---|---|---|
| `UNAUTHORIZED` | 401 | The request lacks, or has no valid, product principal: no JWT carried, signature / deployment aud / current dual versions / subject policy not satisfied, expired, disabled or the product is not registered; a probe cannot be used for ordinary business APIs | SK-09, DI-03 |
| `FORBIDDEN` | 403 | Product authentication holds, but the operating subject does not match the original source, including a source product / user mismatch in creation retries, message sending or forking; it MUST NOT borrow another subject's session or accepted source to continue operating. A missing principal is still UNAUTHORIZED; no synonymous error code is added | SK-09, DI-03, DI-04 |
| `ENGINE_UNAVAILABLE` | 503 | When the engine is draining for shutdown, a deployment guard that must be held is not held, or the engine's own storage or execution is unavailable, new requests are rejected after product authentication and before body decoding and route handling, writing no facts or device side effects; a storage or execution fault found while handling a route (session creation, input withdrawal, stop, history, observation, product identity, abandoning a process, stopping a subagent, the product authorization storage behind a Device operation) is reported the same way, and at that point no fact has been written. No automatic resending. A local product registration that is already closed is still NOT_FOUND | N-12, N-15 |
| `RESULT_UNKNOWN` | 503 | A device side-effect request that has been sent lacks a deliverable trusted receipt; the device may already have executed. The caller first checks the device, then decides whether to explicitly start a new operation. When image materialisation meets this result the message is not accepted | DO-07, DO-11, DV-30, SK-11 |
| `CONTEXT_TOO_LARGE` | 400 | The projection input of `/v1/sessions/context`, or the complete successful JSON response, exceeds that read surface's resource limit. The whole read is rejected | SV-14, SK-10 |
| `PAYLOAD_TOO_LARGE` | 413 | The file upload content or the multipart envelope exceeds the dedicated DO-07 limit; the file is not written; ordinary product JSON sets no transport byte limit, and the admin interface keeps its own independent limit and error contract | SK-10, DO-07 |
| `RESOURCE_EXHAUSTED` | 503 | Capacity the Engine or the Device reserved for this one operation (an upload slot, a frame or file byte budget, a directory collection limit, a terminal input limit and so on) is temporarily used up; the operation was not sent and not executed, and a later retry may succeed. It is not the request itself exceeding a limit (that is `PAYLOAD_TOO_LARGE` or `INVALID_ARGUMENT`). When a Device producer answers with this code the Engine forwards it unchanged | DO-07, DO-14 |
| `INVALID_ARGUMENT` | 400 | Request parameters are malformed: a required field missing, a value outside the enum, a wrong paging parameter or event-stream revision, a `request_id` containing U+0000, a response whose outcome is not in the closed set of its kind or whose kind is wrong, an approval with `reviewer` of `ai` sent to the human response entry (meaning an AI approval does not accept a human response, SV-06) | SK-03, SK-08, SK-10, SV-02, SV-06 |
| `INVALID_BACKGROUND` | 400 | The background message structure or tool batch pairing of `/sessions/create` is illegal; `error.details` gives the position and reason | SK-01 |
| `INVALID_CONFIG` | 400 | Request configuration validation failed; `field` names the field path (CF-01, DC-02) | SK-01 |
| `MODEL_CONFIG_REQUIRED` | 400 | The execution point finds that this agent has never taken in a message carrying configuration — there is no fallback model, so when the product gives none the request is rejected (CF-01 revision) | SK-01 |
| `AGENT_NOT_FOUND` | 400 | The target agent of a send, a stop or an observation (history interface, event stream) is not in the session | SK-03, SK-05, SV-02, SV-03 |
| `NOT_A_SUBAGENT` | 400 | The id given to stop a subagent is the main agent's: the main agent goes through `/sessions/stop`, and the single-target subagent entry accepts subagents only | SK-05, S-06 |
| `RUN_NOT_FOUND` | 400 | The history interface reads one run with `run_id`, and this agent has no such run | SV-02 |
| `STORAGE_CORRUPTED` | 500 | During timeline tool-card hydration the referenced end row is missing or its digest does not match, or the row type or call ownership does not match; only a fixed safe explanation is returned, leaking no original text, digest, SQL or internal exception | J-02, SV-01 |
| `JOURNAL_FORMAT_UNSUPPORTED` | 500 | During timeline tool-card hydration the format of the referenced end row is higher than the currently supported version; explicitly rejected with a fixed safe explanation | J-02, SV-01 |
| `SESSION_NOT_FOUND` | 400 | The session of a fork, an archive or an unarchive does not exist, or the session of a same-generation withdrawal does not exist within the calling product's scope | SK-02, SK-04, SK-07 |
| `INPUT_NOT_FOUND` | 400 | The specified input has already been read in, already withdrawn, never entered the inbox, or the arrival number of the pending input does not match | SK-04, IB-07 |
| `BLOCK_NOT_FOUND` | 400 | The pending-response item in the session does not exist or is already closed | SK-08, SV-06 |
| `REQUEST_CONFLICT` | 409 (`/sessions/create`, `/sessions/fork`, `/sessions/rewind`, `/sessions/archive`), otherwise 400 | The same persisted request identity with different content (an operation with a persistent idempotency contract such as creating a session, a message or a fork); a new Direct device call is not rejected for a repeated id on this basis | SK-01, SK-02, RQ-02, DO-11 |
| `AGENT_BUSY` | 400 | Rewind requires the agent to be idle (RW-02), and it is currently not idle | RW-02 |
| `ARCHIVE_BLOCKED` | 400 | An archive precondition is not met; `error.details` provides the activity state, the pending-response count and the queued input count | SK-07, AR-01 |
| `ARCHIVE_DELETE_DISABLED` | 403 | The deployment has not explicitly enabled `server.allow_archive_delete`; the product is forbidden to delete archived content early | SK-07, AR-04 |
| `SESSION_NOT_ARCHIVED` | 400 | The session of this product to delete early is still a hot session; deletion is rejected | SK-07, AR-01 |
| `SESSION_ARCHIVED` | 400 | An operation that requires a hot session during acceptance is performed on an archived session (stop, withdraw, respond, send-message acceptance re-verification and so on) | SK-07, AR-01 |
| `DEVICE_UNAVAILABLE` | 503 | A user message carries images but no device is available to materialise them, or materialisation fails (SK-11); during a device operation the device cannot be connected (except the DO-05 liveness probe, which truthfully returns `reachable: false`); no row is written | SK-11, DO-14 |
| `DEVICE_NOT_FOUND` | 400 | The device definition in a device operation request body is missing or illegal (`id` missing, `type` not recognised) | DO-01 |
| `DEVICE_UNSUPPORTED` | 400 | The device did not report the capability this operation needs (such as shell); the request was not sent | DO-09, DV-02 |
| `PATH_NOT_FOUND` | 400 | The source of a read, a directory listing or a move does not exist | DO-06, DO-08 |
| `PATH_EXISTS` | 400 | A file of the same name already exists when creating a directory; the target of a move already exists and `overwrite` was not given | DO-08 |
| `NOT_A_FILE` | 400 | The path read as a file is a directory | DO-06 |
| `NOT_A_DIRECTORY` | 400 | The path of a directory listing is not a directory | DO-06 |
| `FILE_CONFLICT` | 400 | A file write requires create-new only, the target already exists, and the original entry is kept | DO-07, DV-16 |
| `PROCESS_NOT_FOUND` | 400 | This session and agent have neither an active registration nor their own background start declaration | DO-13 |
| `PROCESS_LOG_UNAVAILABLE` | 400 | The original controlled log is unavailable and there is no path, or a non-zero original-stream cursor cannot be used for the file fallback, or the file snapshot exceeds 2 MiB / the length changes while opening; when SSE is already established the stream is closed with an error frame of the same code, and a non-zero fallback prompt starts a new observation from 0 | DO-13, BP-12 |
| `DEVICE_UNREACHABLE` | 400 | The device connection failed, timed out or disconnected while reading the response; a fixed safe explanation carrying the producer's dispatch_stage / result_certainty, not equating a connection error with not executed | EX-04 |
| `DEVICE_TLS_VERIFICATION_FAILED` | 400 | HTTPS device certificate verification failed; when the handshake does not pass, the device request was not sent. The liveness probe returns `reachable: false` and this error code with HTTP 200 | DV-39 |
| `NOT_FOUND` | 404 | The path is not any route | — |

Responding to an item that is already closed or does not exist returns `BLOCK_NOT_FOUND` (SK-08). When the engine's waiter settles an already-closed process again, it returns the process closure state per BP-08.

## 异常和边界场景

> 本表为机器契约值（场景的 `edge:` 字段引用它），在 edge 契约迁入 `contracts/` 之前保持中文。表上方的章节与下方各节的正文是英文权威。

| 场景 | 结果 | 约束 |
|---|---|---|
| 实现抛出一个不在目录里的码 | 引擎自己的测试失败（Rust 路由及其抛出的码由它们钉住）；SDK 的表或规范路由表与目录不一致时 openapi.mjs 失败 | 本章 |
| 目录里的码在实现里不存在 | 同一组引擎测试失败（目录双向闭合，多或少都失败） | 本章 |

## Key trade-offs

- **Error codes are a catalogue, not a convention**: chosen — a closed set + a machine contract (`x-errors`). Rejected: the implementation raises codes off the cuff and the documentation ratifies them afterwards — the product cannot branch on codes, and a new code quietly appearing is a breaking change.

## Glossary

### Terms coined here

| Term | Definition | Used for |
|---|---|---|
| error code catalogue | The closed list of all entry rejection codes, one copy each for humans and machines, corresponding one to one | The product handles failures by code; the contract check guards it |
