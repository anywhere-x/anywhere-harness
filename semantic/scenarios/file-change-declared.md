---
id: file-change-declared
title: The tool declares a file change when a file write succeeds
proves: [TL-16]
edge: [工具与权限：写入时目标还不存在, 工具与权限：目标是二进制或写入前读不到, 工具与权限：补丁超过上限, 工具与权限：旧文本或新文本超过 1 MiB 或 20000 行]
---

# The tool declares a file change when a file write succeeds

English | [中文](file-change-declared.zh.md)

## Given

Text files can be created and modified on the agent's current device. The product wants to draw what changed on the card at the end of this tool call. The model will afterwards also see the result body of this call.

## When

1. Create a new text file with `Write`.
2. Modify one passage of this file with `Edit`.
3. Then overwrite an existing binary file with `Write`; in another call the target cannot be read before the write, and the write itself still completes.
4. Use `Write` to write a text with a very large diff, so that the patch exceeds the limit.
5. Use `CopyFile` to copy a text into a new file.
6. Use `Write` to modify an old file over 1 MiB, and an old file over 20000 lines.
7. Switch workspace before the write has ended, then modify the file on a second device; the two devices use the same path. Rebuild an old journal that has only the original dispatch identity, and an old journal where even the identity is missing.

## Then

- The creation call succeeds, the file change is marked as created, the path is the absolute path on the device, and the patch carries diff block headers and no file headers; the added and deleted line counts match the whole diff.
- The modification call succeeds, the file change is marked as modified, and the context lines up with the adjacent lines before and after the change.
- The two calls for binary and for an unreadable target still succeed, without a file change.
- The over-limit patch is truncated and marked as truncated, and the added and deleted line counts are still the complete count.
- When the text copy succeeds, the target file carries a file change.
- The two calls over 1 MiB or 20000 lines still succeed with a file change, the added and deleted line counts are not computed, and the patch is empty and marked as truncated; the call over 1 MiB does not read the whole old file in.
- The result body the model sees contains no patch. The same file change can be read on the timeline's tool card for this call and in the document change event.
- New results of `Write` and `Edit` directly declare the really written device id, and switching workspace during a write does not change the already bound identity. Two devices with the same path still have different ids. Rebuilding an old journal keeps a declared id as is; a missing id is omitted, not looked up and filled in, and not defaulted to local; public tool cards and document events contain no internal path or permission facts. Existing views are not rebuilt in full at startup.

## Glossary

- **File change** means the diff declared when a tool successfully writes a file.
