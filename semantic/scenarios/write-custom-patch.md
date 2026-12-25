---
id: write-custom-patch
title: File writing is expanded by the model's protocol and authorised file by file
edge: [地基：Responses 自定义补丁工具首次声明和多轮重放, 工具与权限：整批已批准，后续文件段执行失败]
proves: [TL-02, TL-04, TL-05, TL-16, TL-37, PM-21, PV-03, DV-16]
---

English | [中文](write-custom-patch.zh.md)

## Given

The product opens only Write, and the workspace has ordinary files and directories containing files.

## When

1. Submit add, modify and delete patches respectively with a Responses model, and check the next turn's request and the commit record.
2. Try deleting a directory, modifying text that does not match, and writing to a forbidden path.
3. Add, edit, delete, rename and edit after moving within the same call; place a forbidden path, a target needing approval, a wrong original text and a nonexistent update target at the end of the batch respectively. Point an add and a move at an existing file, then modify the same path consecutively.
4. Submit several modification blocks in order, including duplicate original text, pure context and appending; try a modification that requires searching backwards. Simulate a lost write receipt and a move whose write succeeds but whose source deletion fails.
5. Delete and move an ordinary file through a directory alias, then try deleting and moving a final-level symbolic link.
6. Under the same Responses protocol let the main agent and the subagent each choose a model that supports custom tools and one that does not. After the capability is turned off, continue the conversation with an existing patch, then switch protocol or exclude the file-writing group with `!Write`.

## Then

- Responses provides only the custom tool `apply_patch`, receiving text directly. The next turn's model request keeps `apply_patch`, and the tool results are paired with the original call ids; the tool name the engine records is `apply_patch`. When the custom-tool capability is turned off, only Write and Edit are provided, the historical calls and results are converted in pairs to the function format, and no custom-tool type or capability field is sent. Other protocols still provide Write and Edit.
- Every confirmed operation has its own line count, path and status; a move keeps the source path. If any path is refused the whole batch is not written; even when only the last target needs approval the whole batch MUST wait. After approval an add and a move overwrite the existing file, and a repeated path uses the result of the earlier section. When the original text or the target of a later section does not exist, the earlier writes are kept and what follows is skipped. A lost receipt is not retried; when the target write is confirmed but the source deletion fails, the written target and the source whose deletion failed are shown separately.
- Search forwards in order, and the first is taken among equal priorities; when it cannot search backwards, that file section is not written. A parent-directory alias is usable, and both the final-level link and the original file it points to are kept.
- Changes act only on authorised files, and a deletion record declares deleted. An invalid operation does not modify the target, and the directory content is kept. After `Write` is excluded there is no write tool.

## Glossary

- Patch: the text stating how a file is added, modified or deleted.
