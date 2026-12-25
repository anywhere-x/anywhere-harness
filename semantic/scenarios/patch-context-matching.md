---
id: patch-context-matching
title: A patch modifies exactly by graded locating and context matching
edge: [工具与权限：补丁定位或上下文需要容错]
proves: [TL-16, PV-03]
---

English | [中文](patch-context-matching.zh.md)

## Given

The file has repeated passages, locator lines with different indentation and punctuation, and context with whitespace differences.

## When

1. Use a pure context block to skip the first repeated passage, then use `@@` to modify the second one. Try searching backwards out of order, appending pure added lines, an end-of-file marker and superfluous trailing blank lines.
2. Locate with exact, trailing-whitespace-different, leading-and-trailing-whitespace-different and Unicode-punctuation-different text, using these four grades of matching for kept lines and deleted lines respectively.
3. Submit patches with several hits of the same grade, a deleted line whose indentation or punctuation differs, an illegal fragment-replacement marker, and a patch lacking the content to change.

## Then

- Search from after the previous block, and the first hit of the strictest grade that can match is taken; a pure context block advances the position, and an identical replacement is allowed. Pure additions append, and an end-of-file locator matches only the end of the file.
- Context content and line breaks keep the file's original form, added lines keep the text the model provided, and deleted lines allow graded matching. Added lines follow the first line break, and the last line gets a line break filled in.
- Searching backwards and matching a non-whole-line fragment fail; that file section is not written, and the model receives the corresponding error.

## Glossary

- Locator line: the whole line of text that determines the starting point of the subsequent search in the file.
