---
id: sdk-entry
title: Product entry: creating a session, sending a message, withdrawing, stopping, archiving
proves: [SK-01, SK-03, SK-04, SK-05, SK-07, RQ-02, IB-03, W-02]
edge: [服务接口：同一请求编号重发创建会话, 服务接口：撤回已读入的消息, 服务接口：归档时有子代理在跑]
---

# Product entry: creating a session, sending a message, withdrawing, stopping, archiving

English | [中文](sdk-entry.zh.md)

## Given

The product `app-1` is connected to the engine. The caller is identified as `app-1`.

## When

1. The product creates a new session with request id `R-1`: only the main agent id `m` is given, with no message and no configuration. The session has only the main agent's first row `session.created`: the inbox is empty, nothing is woken and no run is produced. The engine allocates the session id and registers the creation fact by product and request id.
2. A network retry sends the same `R-1` once more: it lands on the same session and creates no second one; with consistent content it returns the original `created` receipt.
3. The product sends the first message `R-2` (body, images and the complete configuration): the entry writes the inbox, decides the wake per W-02, and immediately returns "delivered".
4. The product withdraws `R-2` (not yet read in): the inbox row is deleted, with no trace in the journal.
5. The product stops the main agent: the entry winds down per S-05; the running subagent keeps the execution right and goes on working, and no subagent stop delivery is produced.
6. The product requests archiving: subagents running → rejected with a list; all idle, notifications delivered, no in-flight delivery → executed.

## Then

- The same product retrying the same creation request gets the original session id (SK-01, RQ-02).
- Creating a session itself produces no run and no input card; the first message's arrival is what starts things (SK-01).
- Sending a message does not wait for the run; it returns once the inbox is written (SK-03).
- Withdrawing an already-read-in message is rejected (SK-04, IB-07).
- Stop takes effect asynchronously, and the view can be queried for wind-down progress (SK-05).
- When archiving is rejected it returns the list of reasons (SK-07).
