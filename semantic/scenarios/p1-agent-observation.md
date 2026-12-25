---
id: p1-agent-observation
title: The main agent and subagents of the same session continue reading independently
proves: [SV-01, SV-02, SV-03]
edge: [服务接口：同一会话分别观察主代理及两个子代理]
---

# The main agent and subagents of the same session continue reading independently

English | [中文](p1-agent-observation.zh.md)

## Given

A session has a main agent and two registered subagents. The main agent is idle and one subagent is still executing. Each agent's history and latest title differ, and another product has the same session and agent ids. This set of behaviours is verified separately on SQLite, PostgreSQL and MySQL deployments.

## When

1. The product opens the first screens of the three agents, respectively paging, viewing complete Runs and subscribing to live progress, then reads the session status. Contrast the main agent's default request with an explicit request.
2. The product swaps the cursors of the main agent, a sibling agent, another session and another product, and also uses a paging cursor for a subscription. Attempt to read a target not yet registered, archived or without authorisation, and query another agent's Run.
3. One target disconnects and continues with its own observation cursor. Another target loses a commit hint and then receives a late live preview. During the connection revoke one observer's access right.
4. After the main agent rewinds, the product reads the three targets with the pre-rewind paging and observation cursors. Then archive and restore the session, and read again with the pre-archive cursors. The product also opens the source agent's details in the forked history, then revokes that source's access right.

## Then

- All snapshots carry the same real main agent id and creation metadata, and explicitly declare their respective observation target. Each target reads its own history, Run, title, inbox and live preview. The main agent snapshot is `idle`, and the session status and the still-executing subagent's snapshot are `running`. The default request is consistent with an explicit read of the main agent. Pending-response items are delivered per the scope of SV-12.
- A cursor whose format, operation kind or scope does not match returns `INVALID_ARGUMENT`. An unknown, not-yet-registered or unobservable agent returns `AGENT_NOT_FOUND`. A target without the designated Run returns `RUN_NOT_FOUND`.
- Each connection recovers from its own most recently confirmed position. Catch-up after a missed notification is consistent with the first screen and normal updates at the same commit position. A late preview is handled by the entry's replacement relation, and previews do not advance the observation cursor. After revocation `closed/access_revoked` is sent and delivery stops.
- A rewind invalidates only the main agent's old cursors. An archive restore invalidates the old cursors of every target in the session. An expired page returns `{"reset":{"reason":"history_changed"}}`, and a normal last page is declared with `before: null`. An invalidated subscription sends `reset` and ends, and the client rebuilds that target and discards the in-flight reads it issued before the rebuild.
- A reference in the forked history opens the authorised real source session and agent. After the source's access right is revoked it can no longer be read or subscribed to.

## Glossary

| Term | Meaning |
|---|---|
| observation target | the agent currently being read and subscribed to |
| paging cursor | the engine position used to read the target agent's earlier history |
| observation cursor | the engine position used to continue the target agent's subscription |
