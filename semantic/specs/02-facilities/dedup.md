# Request deduplication

English | [中文](dedup.zh.md)

This chapter belongs to the [runtime facilities spec](./README.md). For how constraints are written and numbered, see the spec overview.

## Request deduplication

Every request coming from the integration layer carries a request id. The same request sent twice MUST get the same result. This builds no table.

- **RQ-01** For a request that writes the journal or the inbox, the request id is the source key of that row: a duplicate request is stopped by `UNIQUE(session, agent, source key)` and produces no write; a request that sends a message queries both the inbox table and the journal (foundation IB-03). The response is recomputed from that row. Product input of SK-03 is deduplicated by session only while it is pending; the same id returns the original admission result and keeps the content of the first admission. After intake or withdrawal the same id can be reused. The product request id and the inbox source key are stored separately; each new input has its own source key, and intake reuses that key.
- **RQ-02** Creating a session looks up the creation fact of the request itself by the authenticated product and the request id, and allocates the session id on first admission. A retry with consistent content returns the original receipt; inconsistent content is refused. Fork and dispatch determine the target by their own identity rules (F-01, SA-03). The main agent id is determined by the creation request or the fork contract (AG-02).
- **RQ-03** Requests that write no journal (read-only) need no deduplication.
- **RQ-04** Rows rewound into the dead zone still occupy their source keys (RW-05): a resend after a rewind MUST use a new request id.

## 异常和边界场景

本表为机器契约值（场景的 `edge:` 字段引用它），在 edge 契约迁入 `contracts/` 之前保持中文。

| 场景 | 结果 | 约束 |
|---|---|---|
| 同一个创建会话的请求送了两次 | 落到同一个会话 | RQ-02 |

## Key trade-offs

- **Request deduplication builds no table**: chosen — the request id is the source key, a duplicate request is stopped by the unique constraint, and the response is recomputed from that row. Rejected: building a separate "request id → response" deduplication table — the source key already guarantees the same thing is recorded only once; a further table would be a second copy of the facts, and one would still have to decide when to clean it up.

## Glossary

### Industry terms

| Term | Definition | Used in this chapter for |
|---|---|---|
| unique constraint | The database guarantees that the combination of certain columns does not repeat | Source-key deduplication |
| idempotent | Doing the same operation several times gives the same result as doing it once | Request deduplication, a delivery taking effect only once |
