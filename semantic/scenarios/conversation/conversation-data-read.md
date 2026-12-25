---
id: conversation-data-read
title: A late detail and the handover of input with a reused id
proves: [CVD-01, CVD-02]
edge: [对话展示：详情在执行版本变化后返回, 对话展示：同号输入先后入箱]
---

English | [中文](conversation-data-read.zh.md)

## Given

A session has one finished run and pending user input.

## When

1. The same run is expanded twice in a row; the run version changes before the detail returns, and it is expanded once more.
2. After the user input is read, another message is sent with the reused request id, and the message list is refreshed.

## Then

- The first concurrent expansions read only once, and the old version is not marked complete; the new version's detail is accepted, and the subscription cursor stays unchanged.
- The formal input takes over its own placeholder, and the newly arrived input is still visible.
