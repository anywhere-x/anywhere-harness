# Out-of-band notification

English | [中文](notify.zh.md)

This chapter belongs to the [runtime facilities spec](./README.md). For how constraints are written and numbered, see the spec overview.

## Out-of-band notification

The product can learn through the `session_idle` Hook that a session has just become idle. Notifications may be lost, duplicated or arrive out of order. The product queries the current facts with the session-state read surface.

### One notification

| Field | Meaning |
|---|---|
| `event` | Fixed as `session_idle` |
| `event_id` | The event id of the idle transition, determined jointly by the product, the session, the triggering agent, the run and the commit position |
| `session_id` | Session id |
| `delivery_id` | The delivery id made up of the event and the receiving Hook, reused on retry |
| `payload` | `{"activity":"idle"}`, the session state at the moment the event occurred |

### Rules

- **H-01** `session_idle` is triggered only when the session has actually become idle and the state has been committed. The main agent's configured `hooks` array declares the async receiving item; the address, request headers and timeout share the fields of HK-01 of the tools and permissions spec. The effective configuration is saved per CF-02.
- **H-02** The engine hands one committed idle transition to that session's configured async Hook. Continued idleness and the acknowledgement of the original batch trigger no new notification. A delivery exists only briefly in the process.
- **H-03** The order in which notifications arrive is not guaranteed. When an idle sending slot is free, the notification of a later idle may be sent independently, even while the previous one is still waiting for a connection or a reply.
- **H-04** Every delivery carries a stable `event_id` and `delivery_id`. Every retry of the same logical delivery reuses the same ids and body. The receiver deduplicates by `delivery_id`.
- **H-05** After a commit succeeds, the commit path hands the idle event to the background sender in a non-blocking way. The event queue has a capacity of 512 and at most 16 events are processed at the same time. Patrol and a restart recover no pending notifications. When the engine shuts down, deliveries not yet completed are terminated.
- **H-06** HTTP 2xx confirms success. HTTP 408, 429, 5xx, a request timeout or a network interruption are retried a bounded number of times per the Hook's `max_retries`; the default count is defined by the Hook configuration contract. The retry interval is defined by `server.session_idle_retry_interval_s`, default 1 second. Exhausted retries record a safe delivery-failure diagnostic. When the sending queue is full or shutting down, the event is dropped and `bus_dropped` is increased. These diagnostics do not affect the session state.
- **H-07** Sending a notification, a receiver hanging and a sending failure MUST NOT block agent advancing, suspension recovery or cross-agent delivery. The commit path is responsible only for bounded enqueuing.
- **H-08** Authentication headers are configured by the product. Encrypted header values are sealed per CF-07 and unsealed when sent to the declared callback address. The notification body carries only the public event fields declared in this chapter.
- **H-09** Abolished.
- **H-10** Abolished.

## 异常和边界场景

本表为机器契约值（场景的 `edge:` 字段引用它），在 edge 契约迁入 `contracts/` 之前保持中文。

| 场景 | 结果 | 约束 |
|---|---|---|
| 对外通知当场重试仍失败 | 投递结束并记录失败诊断，已提交的空闲状态可继续读取 | H-06、H-03 |
| 同一条通知被送出两次 | 重试保留投递编号和公开正文，接收方据此去重 | H-04 |
| 接收方接住连接却不回应 | 会话继续推进，后一次空闲在有发送名额时可独立通知 | H-07、H-03 |
| 发送队列已满 | 丢弃新入队事件并增加 `bus_dropped`，已有事件继续处理 | H-06 |

## Key trade-offs

- The session state is a persistent fact. Idle notification uses a bounded in-process queue, so no long-term pending tasks build up while the receiver is down.
- Sending and committing are independent of each other. A slower callback occupies only its own sending slot, retries reuse the same delivery id, and the receiver deduplicates on it.

## Glossary

| Term | Definition |
|---|---|
| out-of-band notification | The HTTP callback the engine sends to the product in the background after a session becomes idle |
| delivery id | The id by which the receiver identifies the logical delivery of the same event and Hook |
| background sender | The task that takes idle events from the bounded in-process queue and initiates the callback |
