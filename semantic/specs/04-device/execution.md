# Tool execution

English | [中文](execution.zh.md)

This chapter belongs to the [execution device environment spec](./README.md). For how constraints are written and numbered, see the spec overview.

## Tool execution

After adjudication lets a call through and `tool.dispatched` is committed, the execution request is sent to the device; when the device has executed it sends the result back. The semantics of this stretch of road are that request and result are paired by a stable identity; the device declares that it does not deduplicate, and an unknown side effect is not automatically retried (EX-02).

- **EX-01** An execution request carries: the call id, the tool's full name, the arguments, the device id and the timeout duration. The device executes per the request; the timeout duration is declared by the tool source, and the engine sets no timeout on a tool's behalf.
- **EX-02** A device executes only controlled operations, explicitly declares request_dedupe=false, and keeps no history of request execution. request_id only pairs request and response and promises no resend safety; the same request delivered again may execute again. The caller MUST NOT automatically retry a side-effecting operation whose result is unclear, and MUST NOT interpret a device restart, a disconnect or a missing response as not executed. The engine's own duplicate submissions are still controlled by the execution right L-06 and source-key uniqueness C-04.

  Obtaining a STDIO instance still follows the liveness ownership and Key idempotence of DV-24, and a reclaimed handle is not replayed from a general result cache. Duplicate submissions inside the engine continue to be constrained by the execution right L-06 and source-key uniqueness C-04; the device keeps no request ledger. For complete request/result, the standard fingerprint and the acceptance clock see [unified Device v11](unified-device.md).
- **EX-03** An execution result carries: the call id, the outcome (completed / failed), the output, an optional attachment reference (a file path on the device; the raw bytes are not transmitted) and an optional background-process declaration (BP-02). Results are paired by call id, and one call has exactly one outcome (foundation M-03, S-03).
  Request and result are one round trip: after the tool source sends the request to the device it waits for this one result, and only when the result comes back (or this call is judged failed, or stopped and wound down) is `tool.ended` written. So the channel "a result that arrives only after `tool.ended`" does not exist, and the engine handles no late result separately — a duplicate outcome cannot be written in: the outcomes of the same call carry the same source key, and the second is blocked by source-key uniqueness (foundation C-04); on a stop or takeover every later commit of the original executor is blocked by the execution right it has lost (L-06, S-05); the caller does not automatically resend a device operation whose result is unclear (EX-02). For the recovery conditions of a late channel see issue register Q-0002.
- **EX-04** An unreachable device keeps the `DEVICE_UNREACHABLE` connection-error identity; the HTTP discovery, capability-query, send and response-read boundaries expose no URL, credential or raw exception. The error producer MUST additionally declare `dispatch_stage` (`not_sent` / `sent`) and `result_certainty` (`not_executed` / `unknown` / `known`), and the consumer MUST NOT infer them from the body. A failure explicitly not sent ends as failed; one that has entered sending without a trusted response ends as `interrupted`, `interruption=unknown`, the model's tool message being unknown, stating that the operation may have happened and that the state MUST be checked first, and not advising a blind retry. `tool.ended.error` at the same time keeps the safe `{code,detail,dispatch_stage,result_certainty}`, declared as passed through to the timeline and the product, and does not equate a connection failure with not executed. The caller MUST NOT automatically resend an unknown side effect; the device provides no execution deduplication.
  Device receipts of `exec` and `terminal.open` declare result certainty per the unified Device v11 rules. A remote receipt that is paired but lacks a failure-certainty declaration is kept as unknown. A receipt whose state contradicts its certainty is treated as untrusted and handled as sent, result unknown.
- **EX-05** During execution live output may be handed over (foundation R-09): output the device streams out is relayed by the tool source to the bus, carrying the run id and the call id; live output may be lost, the result may not.
- **EX-06** The step in which the tool source sends the execution request to the device MUST NOT block the kernel: a slow device is the norm, and execution hangs on this step asynchronously; waiting for an external result belongs to "wait" (foundation A-03), not to a synchronous call here.
- **EX-07** Attachments: large content in a tool result (files, images) is referenced by a path on the device, carrying the device id; raw bytes appear nowhere in the engine or the journal. Reading an attachment's content is one more execution request.

## 异常和边界场景

> 本表为机器契约值（场景的 `edge:` 字段引用它），在 edge 契约迁入 `contracts/` 之前保持中文。表上方的章节与下方各节的正文是英文权威。

| 场景 | 结果 | 约束 |
|---|---|---|
| 同一调用编号的请求重发 | 再次送达可能再次执行，设备不提供请求历史或恢复证明；调用方不得自动重试结果不明的副作用 | EX-02、DV-30 |
| 一个调用出现了第二条结局 | 来源键唯一挡住（C-04）；停止 / 接手之后原执行者的提交被执行权挡住（L-06） | EX-03、S-03、S-05 |
| 设备连接超时 | 保留连接错误身份；明确未发送为失败，已发送但缺可信响应为 unknown，不自动重试 | EX-04 |
| 设备已经执行但响应丢失 | 明确声明 sent / unknown，模型与产品知道可能已执行；不重发原调用、不伪造后台登记 | EX-04、DV-30 |
| 启动命令的回执状态与结果确定性矛盾 | 拒绝该回执，原请求按已发送、结果未知结案 | EX-04 |
| 工具输出一个 2GB 的文件 | 结果只带路径引用；读它是下一次执行 | EX-07 |
| 执行中设备流式输出 | 实时输出转推总线，可丢；结果必达 | EX-05 |
| 设备受理了请求、结果要过一阵才送回 | 当前形态没有这条路：结果随请求回来之后才写 `tool.ended` | EX-03、EX-06 |

## Key trade-offs

- **The device only executes and keeps no request history**: the device declares that it does not deduplicate, and the caller does not automatically retry a side effect whose result is unclear. The engine's own duplicate submissions are controlled by the execution right (L-06) and source-key uniqueness (C-04); the device introduces no database or request cache for this.
- **Unreachable is not automatically retried**: chosen — the failure is handed straight back to the model. Rejected: the engine retrying automatically — the tool may have side effects, and an automatic retry may run twice on the device; whether to retry is left to the model looking at the failure reason.
- **Large content passes references only**: chosen — attachment = device path. Rejected: inlining bytes in the result — the journal and the context would be burst by large content, and rewind, fork and compaction would all have to handle it.
- **No separate channel for late results**: chosen — "request and result are one round trip, one call has one outcome", and a late duplicate outcome is blocked by the source key and the execution right. Rejected: opening another "dispatched, awaiting result" table in the engine and pairing by call id — existing devices are all synchronous round trips (a direct in-process call locally, HTTP waiting for the response), nobody produces a late result, and building the channel first equals maintaining a set of concurrency and cleanup logic for a producer that does not exist; once the shape of asynchronous execution is settled, add it per the recovery conditions of EX-03.

## Glossary

### Terms coined here

| Term | Definition | Used for |
|---|---|---|
| execution request | The engine's execution instruction to a device, carrying the call id | Pairing request and response; provides no resend guarantee |
| call id | The stable identifier of one tool call: an opaque string assembled from four parts — session, agent, run and call id | Locating a call's response and in-flight control (EX-02) |
| attachment | A reference in a tool result to a file on the device (device id + path) | Large content stays out of the journal |
