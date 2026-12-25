---
id: session-search
title: Searching only the public conversation body of the designated session
proves: [SV-02, SV-01, V-26]
edge: [服务接口：在指定会话中搜索正文]
---

# Searching only the public conversation body of the designated session

English | [中文](session-search.zh.md)

## Given

Two sessions of the same product have the same user input and assistant answer, and the configuration holds private text besides.

## When

1. Designate only one session, and search the user input, an answer fragment differing in case, and the private text, separately.
2. Query the same list as another product, then submit an empty list or a blank query.

## Then

- Only the designated session's public messages hit; the fragment is bounded, and the run, entry and body position can be matched against the details (SV-01, SV-02, V-26).
- The private text and the other product have no hits, and illegal parameters are explicitly rejected (SV-02).
