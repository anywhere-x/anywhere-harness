---
id: http-shutdown-ownership
title: Exclusive protection and dependencies are kept while the exit of admitted HTTP is unconfirmed
proves: [N-12, N-15]
edge: [运行设施：已入场 HTTP 请求在关闭时仍未退出]
---

English | [中文](http-shutdown-ownership.zh.md)

## Given

A local SQLite single deployment is served through the real HTTP entry, holds the fixed exclusive deployment guard, and its temporary database and directory are owned by the deployment. Business requests use valid product credentials, by which one can confirm that a request has passed authentication and the admission check; on one path the business handling does not complete for now, and on another path the client sends only part of the request body.

On the other path the deployment has received the stop request before the HTTP service begins receiving requests. Each stage is confirmed by the facts of the request actually being admitted, the handler actually exiting and the shutdown completing; no fixed sleep is used to judge.

## When

1. Send a complete authenticated business request, and initiate shutdown while the request has been admitted but its business handling has not yet completed.
2. After the shutdown wait times out, request shutdown again; while the original handler has still not exited, inspect the guard, the temporary database and the directory, and try to obtain a second single exclusive qualification on the same database.
3. Let the original admitted request complete its business handling, confirm that the handler has actually exited, then request the shutdown to complete, and inspect the cleanup result of the exclusive protection and the temporary resources.
4. In an independent instance, send an unfinished request body with valid credentials, keep the client connection open, then request the service to shut down, and observe whether the request-body reading and the handler exit.
5. In another independent instance issue the stop request before it begins receiving requests, then start the HTTP service, and observe the service's exit and the resource cleanup.

## Then

- While an admitted business handler is still alive, the shutdown explicitly reports incomplete after a bounded wait; shutting down again still keeps the same lifecycle owner, and stopping new admissions, a shutdown call returning or a wait timing out cannot be treated as the handler having exited.
- While the exit proof is incomplete, the exclusive guard is still valid and the temporary database and directory still exist; a second single cannot obtain the exclusive qualification on the same database. The original admitted request can still use the retained Store to complete the writes it has already accepted, and accesses no destroyed storage.
- After the original handler actually exits, shutting down again can complete; from then on the exclusive protection can be released, and the deployment-owned temporary database and directory can be cleaned up.
- A slow request body is woken by the service closing the connection, ends reading and exits before the client closes the connection on its own; the service completes the HTTP shutdown within a bounded wait, without depending on the client finishing the request body or on a read timeout.
- When the stop request precedes the HTTP service beginning to receive requests, the service can still exit within a bound and complete the shutdown proof, then release the guard and the temporary resources, without waiting for ever because startup and shutdown interleave.

## Glossary

- **Admitted HTTP request**: a request that has passed the real service's authentication and business admission check and whose handler has not yet actually exited, including the request-body reading and business-handling stages.
- **Exit proof**: the fact of the lifecycle owner confirming that the relevant handlers have actually exited; stopping new admissions or a shutdown call returning is by itself insufficient to prove it.
- **Resource retention**: during the period when the exit is unconfirmed, continuing to hold the exclusive guard, the temporary database, the directory and the Store the request still uses, until the shutdown can be completed safely.
