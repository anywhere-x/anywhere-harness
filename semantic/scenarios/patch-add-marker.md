---
id: patch-add-marker
title: Adding a file tolerates only one standalone modification block marker after the file header
proves: [TL-16]
edge: [工具与权限：新增文件头后多写一个独立的 `@@`]
---

English | [中文](patch-add-marker.zh.md)

## Given

The model uses `apply_patch` to add a file, and in the tool declaration an added line starts with `+`.

## When

1. One patch adds two files, each with one extra `@@` line after the file header; the bodies include `+@@`, a blank added line and an ordinary added line.
2. Try two consecutive `@@`, a `@@` carrying locator content and a bare `@@` after the body, each with a legal add-file section placed before the failing file section.

## Then

- Each file section ignores only the one `@@` line right after the file header, and adds no blank line. `+@@` writes `@@`, and the blank added line and the other body text are kept as they are. The history call keeps the original input, and the change receipt counts only the lines actually written.
- An illegal marker rejects the whole patch before dispatch. The error points out the input line number, and suggests removing the marker, starting an added line with `+` and how to write the literal `@@`; it does not echo the body.

## Glossary

- Bare marker: a modification block marker without the added-line prefix `+`.
