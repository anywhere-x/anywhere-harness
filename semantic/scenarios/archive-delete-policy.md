---
id: archive-delete-policy
title: Automatic archive retention, policy deletion and lifecycle retries that are safe to repeat
proves: [AR-01, AR-03, AR-04, AR-05, AR-08, AR-10, AR-13, SK-07, SK-09]
edge: [地基：产品提前删除归档内容或重试生命周期请求]
---

English | [中文](archive-delete-policy.zh.md)

## Given

Two products each have their own sessions; the target session has an idle main agent and subagents, with no in-flight delivery and no background process. The engine uses isolated test data, and the database clock can be driven past expiry under test control.

## When

1. Archive the session without declaring a deployment policy, and retry archiving; early deletion is rejected. Startup fails when the boolean or the retention period is configured invalidly.
2. Explicitly allow early deletion and override the deployment retention; complete two rounds of archiving with different request ids; patrol before the due time keeps the content, and patrol at the due time automatically empties the whole session.
3. Call early deletion against this product's hot session, an unknown session and another product's session. After deleting this product's archived session, retry the deletion, archiving and restore.
4. Simulate a failure halfway through emptying the whole session; let cancel-archive, archiving again and deletion compete respectively, and restore the run.
5. Retry archiving and cancel-archiving respectively; attempt to cancel archiving on a never-archived and on an already-purged session, and attempt to reuse the identity after purging.

## Then

- The default retention period is 7 days (604800 seconds); the deployment override writes the database deadline; the period MUST be a positive finite number, and the boolean policy can only be a boolean value.
- The default policy forbids a product from deleting early. Once allowed, it only empties the content of this product's own archived whole sessions, and rejects hot sessions and other products' sessions. The first deletion returns deleted; after purging, deletion, archiving and restore all return that the session does not exist.
- Emptying either succeeds entirely or rolls back entirely; if cancel-archive completes first, deletion rejects the hot session; if archiving again completes first, deletion only handles the current whole session inside the lock.
- Automatic cleanup and early deletion both keep product ownership, the purge marker and the ban on reusing identities; after purging nothing can be restored or written, and device files are unaffected.
- An archive retry explicitly confirms archived, the agent set and the original retention stay unchanged and there is no duplicate marker; a restore retry explicitly confirms restored with no duplicate marker; unknown, never-archived or already-purged sessions do not pass restore off as successful.
