---
id: read-result-source-budget
title: Read pages over the original file by the delivery budget and keeps the exact position to continue from
proves: [TL-19, TL-20]
edge: [工具与权限：Read 省略长度或给超大长度并逐页读取 Unicode 原文件, 工具与权限：Read 批次份额为零并在持久恢复后继续调用, 工具与权限：非 Read 工具显式声明源头已限制正文]
---

English | [中文](read-result-source-budget.zh.md)

## Given

The product declares a single-result and a whole-batch tool result budget, and on the current device there is an original file containing Chinese characters, emoji and other UTF-8 characters.
One model answer may declare several Reads, and the device can be called locally or through remote HTTP.

## When

1. Omit the read length or give a length far beyond the budget, and keep reading the original file by the next byte position each page returns.
2. Use a fixed budget, a window-percentage budget and a byte target smaller than one character respectively, checking both the character and the byte limits.
3. Make the number of Reads in one answer exceed the batch token budget, complete some of the calls, reopen the persistent store, and then complete the remaining calls in reverse order.
4. Use a zero-body budget on an empty file, the start of a non-empty file and the end of a file; on a direct call, give no runtime budget and give a positive character budget respectively.
5. Repeat the paging from a local and from a remote HTTP device, observing the read length of the requests, the returned body and whether a copy is produced.
6. Inspect Read's persisted result declaration; have another kind of tool explicitly declare that the body is already limited at the source, and check how the runtime consumes the declaration.

## Then

- The Read body contains at most this call's character quota, the byte target still constrains the segmentation, and UTF-8 characters are always complete; continuing from the byte count of the body actually returned, the original text can be assembled back completely, with nothing missing or repeated.
- Each page accurately declares this page's byte count, the next byte position and whether the end of the file is reached; when there is still content, the remaining content and continuation guidance are given. Read generates no offloaded copy and no offload-failure reminder.
- A zero share returns an empty body, does not advance the position, accurately declares EOF and points out the budget exhaustion; persistent recovery and completion order do not change each call's share decided by the original declaration order.
- The local and the remote device read only a finite segment commensurate with this page's quota, and do not read the whole text first because the length is omitted or very large; a direct call with no runtime budget can still read the complete original text.
- Read explicitly declares the source-bounded policy, and the declaration is persisted with the result. After another tool declares the same policy, the runtime likewise skips the generic trimming and offloading; consumers handle by the declaration only, and do not recognise by tool name.

## Glossary

- **Next byte position** means the position after the body actually returned in the original file, corresponding to the `next_offset` the result declares.
