---
id: archive-child-target-rejected
title: Archiving and unarchiving reject a named subagent
proves: [AR-11]
edge: [地基：单独归档某个子代理]
---

English | [中文](archive-child-target-rejected.zh.md)

## Given

The product has a session containing a main agent and a finished subagent.

## When

1. The product submits an archive request naming both the session and the subagent.
2. The product archives the whole session normally, then submits an unarchive request carrying the subagent.
3. The product unarchives the whole session.

## Then

- Both requests carrying the subagent are rejected.
- Whole-session archiving and unarchiving both include the main agent and the subagent.

## Glossary

- **Whole-session archiving** handles all agents of the same session together.
