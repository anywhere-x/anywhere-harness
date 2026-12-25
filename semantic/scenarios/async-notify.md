---
id: async-notify
title: Notify after a session goes idle, handling slow callbacks and failures independently
proves: [H-01, H-02, H-03, H-04, H-05, H-06, H-07, H-08]
edge: [运行设施：对外通知当场重试仍失败, 运行设施：同一条通知被送出两次, 运行设施：接收方接住连接却不回应, 运行设施：发送队列已满, 服务接口：hook 连续失败]
---

# Notify after a session goes idle, handling slow callbacks and failures independently

English | [中文](async-notify.zh.md)

## Given

The product declares a `session_idle` callback and an encrypted authentication header, and allows one retry on failure.

## When

1. The session finishes a run and becomes idle. The product receives the callback, looks at the session state, and holds off replying to this callback.
2. The product submits input again. The second run completes as usual and emits a new idle notification. The receiving end lets the second notification succeed and replies 429 to the first.
3. The receiving end checks the retry of the first notification, then returns 503. Check the delivery-failure diagnostic and the current session state.
4. Pause consuming notifications and fill the sending queue, then hand in one more idle event. Look at the drop count and the events already in the queue.

## Then

- When the notification is sent, the session's idle state has already been committed. While the first notification is still waiting for a reply, the second run and the second notification can complete.
- One idle transition has one event id. Different events and deliveries each have their own identity; a retry keeps the original ids and the complete public body. Credentials are delivered through the declared authentication header.
- After the retries are exhausted the delivery ends, and a failure diagnostic recording the delivery id is written. The session stays in the committed idle state.
- When the queue is full the drop count is increased once, the events originally in the queue are kept, and the caller gets a return at once.
