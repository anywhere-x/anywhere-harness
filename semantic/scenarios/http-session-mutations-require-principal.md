---
id: http-session-mutations-require-principal
title: An unauthenticated HTTP request cannot change a session that has an authenticated creator
proves: [DI-03]
edge: [服务接口：无认证的 HTTP 请求修改会话]
---

English | [中文](http-session-mutations-require-principal.zh.md)

## Given

The product creates a session as an authenticated identity through the real HTTP entry. The storage has recorded this session's creator.

## When

1. Send requests through HTTP without authentication, attempting respectively to send a message to the session, to retry the original creation request, and to fork from that session.
2. Check the session's inbox and persistent journal.

## Then

- All three requests are rejected with 401 `UNAUTHORIZED`.
- The message does not enter the inbox, no new journal is produced, and the original creation fact stays unchanged.

## Glossary

- **authenticated creator**: the product identity persistently declared when the session was created.
