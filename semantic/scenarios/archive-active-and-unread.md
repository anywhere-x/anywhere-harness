---
id: archive-active-and-unread
title: The execution right blocks ordinary archiving, and unread input is restored with the session
proves: [AR-01, AR-12, AR-15, IB-10]
edge: [地基：执行权已取得但执行开始尚未提交, 地基：归档时子代理还在跑, 地基：归档时收件箱里还有没读入的消息]
---

English | [中文](archive-active-and-unread.zh.md)

## Given

The main agent can obtain the execution right. The session afterwards has a running main agent and subagent, and a user message not yet intaken.

## When

1. After the main agent obtains the execution right, ordinary archiving is requested before the run start commits.
2. While both the main agent and the subagent are running, ordinary archiving is requested again.
3. The product explicitly authorises winding down first and then archiving, then unarchives and reads the inbox.

## Then

- The first archiving is rejected, and the original executor can still start the run with the same credential.
- The second ordinary archiving is rejected, and the main agent and subagent still hold the execution right. Only after explicit authorisation are both runs wound down.
- After unarchiving, the previously unread messages are still there, keeping the original arrival order and send time.

## Glossary

- **Execution right** means the valid credential that permits an agent to advance the current run.
