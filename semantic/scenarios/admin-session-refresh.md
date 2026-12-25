---
id: admin-session-refresh
title: A valid session is recovered after the admin page is refreshed
proves: [AM-02]
edge: [服务接口：管理员刷新、重开或在多个标签页打开管理页]
---

English | [中文](admin-session-refresh.zh.md)

## Given

The admin has already logged in, and the browser still holds a valid admin Cookie.

## When

1. Refresh the admin page, and open the same admin address in another tab.
2. Attempt to recover the session from another origin. Log out, then refresh again.

## Then

- A valid session can continue viewing the admin page without re-entering a password. The two tabs can continue using the same valid session.
- Recovery neither changes the admin Cookie nor extends the session's absolute expiry. The CSRF token still stays only in page memory.
- Another origin cannot retrieve the token. A logged-out or expired session MUST log in again.
