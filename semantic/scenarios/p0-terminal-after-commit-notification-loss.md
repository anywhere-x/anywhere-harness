---
id: p0-terminal-after-commit-notification-loss
title: The closing is committed but the notification is lost, and the only formal final state can still be read
proves: [C-01, C-02, C-03, T-10, S-07, L-05, MB-02]
edge: [服务接口：提交后、推送前提交方节点崩溃, 服务接口：SSE 连接长时间没有事件]
---


# The closing is committed but the notification is lost, and the only formal final state can still be read

English | [中文](p0-terminal-after-commit-notification-loss.zh.md)

## Given

Reuse the isolated environment and plain-text input of the [first-message path](p0-first-message-observation.md). The product has applied one `update` before the closing, recording its observation cursor, active `run_id` and Run entry `item_id`.

## When

1. Let the Mock complete the answer and confirm that the closing transaction has committed successfully. Force the original node to exit before that commit's observation notification is published. Write nothing more to the session during the test, guaranteeing that it is the last notification that is lost.
2. SQLite starts a new process on the same database file, and the cloud side observes from another node that is still alive. The product reconnects with the last confirmed cursor, and separately issues one status read and one opening-screen read. Trigger the ordinary recovery check, and check the later model calls and the persistent result.
3. Rerun once on its own. Keep the SSE connection alive, make sure the client has confirmed the `update` immediately before the closing, drop only the closing notification, and keep the committed views needed to catch up from that revision. Produce no session update afterwards, and wait for the server's periodic check of the session revision.
4. In an independent Store case, let the closing transaction commit successfully but let the Runtime not receive the commit receipt. Resubmit the original batch with the same stable identity and content.

## Then

- One independent read can see the formal reply, the `completed` outcome of the same Run entry and the `idle` snapshot even without the notification. The reply, step closing, Run final state and lease release have been committed together.
- In step 2, when the reconnection can catch up continuously it delivers the saved closing `update`, and when it cannot it sends `reset` and ends the connection. After rebuilding from a new opening screen the same `item_id`, `rev` and outcome are obtained. The surviving connection in step 3, even with no later notification, MUST deliver the closing `update` from the committed views within the bounded revision-check deadline. Repeated reads and late frames do not display the formal result twice.
- A successor executor does not call the model again, does not reopen the closed Run, and does not write the reply or final state once more. Repeated reads still correspond to the same reply, the same Run and the same single formal closing.
- The resubmission in step 4 returns the committed original closing. The journal, views and observation revision stay unchanged, and the original Run's lease is still released.

## Glossary

| Term | Meaning |
|---|---|
| closing commit | The formal reply and the ending facts, together with the session state and lease changes, take persistent effect |
| observation notification | The message hinting the observation connection that there is a new commit; when it is lost the closing can still be found from the database |
