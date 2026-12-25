---
id: adjudicate-crash-reread
title: A crash before the decision commits, and the node taking over asks the hook once more
proves: [HK-07]
edge: [工具与权限：判定后、提交前节点崩溃]
---

# A crash before the decision commits, and the node taking over asks the hook once more

English | [中文](adjudicate-crash-reread.zh.md)

## Given

Reproduce with a real engine process and a scripted model service. One tool call of the main agent has already asked the synchronous hook, and before the conclusion is committed into the journal the node crashes.

## When

1. The node taking over cannot see that uncommitted conclusion, re-decides from the start, and the hook is called again.
2. The second call goes by the rules and configuration at takeover. When the two conclusions differ, the takeover one prevails.

## Then

- A conclusion that did not enter the journal counts as never happened.
- The hook MUST withstand the same call being asked twice, and MUST NOT assume each call is asked only once.

## Glossary

- **Synchronous hook** means the pre-call hook and the approval hook. Their calls themselves do not enter the journal, and a crash before the conclusion commits means asking once more.
