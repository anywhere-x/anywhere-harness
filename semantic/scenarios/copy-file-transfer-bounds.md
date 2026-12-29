---
id: copy-file-transfer-bounds
title: CopyFile copies files of any size by chunked append, publishes progress, and leaves the target unchanged on failure
proves: [DV-36, DV-52]
edge: [执行设备环境：复制普通文件、空文件与大于单次读取上限的文件, 执行设备环境：复制耗时超过一个准入时钟窗口, 执行设备环境：设备对某一块判定其样本已过期, 执行设备环境：某块读取失败、块之间不衔接或追加被拒, 执行设备环境：复制期间来源的路径、长度或修改时间改变, 执行设备环境：已送出的追加或 `commit` 缺少可信回执, 执行设备环境：设备不支持分块追加写, 执行设备环境：未知或已结束的 `append_id`、超限的块、长度或摘要不符的 `commit`, 执行设备环境：设备在追加中途重启, 执行设备环境：追加进行中超过 24 小时，同目录又发起另一次 `begin`, 执行设备环境：进行中的条目已达 256 条时再发起 `begin`, 执行设备环境：某条目连续 24 小时没有任何模式指名, 执行设备环境：复制进行中前端查看工具卡]
---

English | [中文](copy-file-transfer-bounds.zh.md)

## Given

An agent calls CopyFile between two workspaces, both ends supporting chunked append. The source device provides `stat` declaring the total length and a range `read`. One old device offering only one-shot complete writes serves as the control. The files are temporary test material.

## When

1. Copy a small file, an empty file and a file several times the single-read cap, each once from a Device bound over direct HTTP and once from a Device bound over reverse WS; watch the tool card while the large file is copied.
2. Copy a file whose transfer outlasts the admission window of the clock sample the binding was opened with; start one copy on a binding whose sample is already at the end of its window, and have the Device refuse one chunk as arrived past its sample's deadline while the engine still counts that sample as good.
3. Make the source fail one chunk read, hand back an offset that does not join the previous chunk, or make the target refuse one append; then rewrite the source file during the copy.
4. Let the target complete the write but lose the completion receipt on the way back.
5. Request a copy to a device without chunked append; send the device an unknown or finished append id, a chunk over the per-chunk cap, or a commit whose length or digest disagrees; restart the target device midway through an append and then append with the old id.
6. Let the device explicitly refuse a commit. Keep one append open for more than a day and begin another in the same directory; open 256 appends and begin a 257th; leave one entry unnamed for a day.

## Then

- All three files are read and appended in chunks, and once the source re-check agrees and the device has checked the whole length and SHA-256 the target is published with one rename, byte-for-byte equal to the source; the binding used changes neither the maximum size that can be copied (DV-36).
- A copy that outlasts the admission window of the binding's clock sample still completes: every chunk is sent under a recently verified sample of the same verified Device, the engine obtains a fresh one once the window is spent, and no chunk is refused for the age of its clock (DV-36, DV-31).
- A copy never uses a sample to its last moment: while the engine's own estimate would still let one more request through, a sample with less than one round trip of its window left is set aside and the request goes out under a fresh one, so a chunk sent at the edge of a sample does not reach the Device past its deadline; a copy that fits well inside one sample takes no extra sample (DV-31).
- The Device's clock decides when a sample has expired. A chunk the Device refuses as arrived past its sample's deadline, before anything was executed, is not the end of the copy: the engine drops that sample, takes a fresh one from the same verified Device and sends the same chunk again under it, with the same request id, since the refused one executed nothing; a second refusal of the same kind is not retried and the copy fails with it (DV-31, EX-04).
- While the copy runs the live document has a `tool_progress` entry for this call whose `percent` advances with each chunk by the transferred share, and the tool card shows that percentage; once the copy ends the engine removes the entry and the tool card is replaced by the committed result, showing no percentage (DV-36, SV-13).
- A failed read, a non-joining offset, a refused append or a changed source makes the copy fail explicitly and abort the append; the target keeps its original content and no half-written file remains (DV-36, DV-52).
- A commit the device explicitly refuses fails the copy with that refusal's own code, `FILE_CONFLICT` included, and the target keeps its original content; the engine aborts the append afterwards as well, so the device holds no entry for a copy that has ended, and the abort never changes the code the caller sees (DV-36, DV-52).
- A lost receipt leaves the outcome as result-unknown without automatic resend; exactly one complete content is on the target; writing again requires an explicit new request (DV-36, DV-30, EX-04, DE-06).
- A device without chunked append fails the copy with `DEVICE_UNSUPPORTED`, with neither the source body nor the target accessed; an illegal append id, an over-cap chunk and a disagreeing commit are explicitly rejected by the device, and the formal file and existing copies are unchanged (DV-52).
- After a device restart the old append id is invalid and explicitly rejected; a private temporary file left midway is not reused by later requests and is cleaned up by the next begin in the same directory once past its deadline, while an append still in progress is never touched by that cleanup however long it has been open, and still appends and publishes (DV-52).
- A device holds at most 256 appends and snapshots in progress: a begin past that bound is rejected with `RESOURCE_EXHAUSTED` and creates nothing, and an entry no request has named for 24 hours is released by the device as if aborted (DV-52).
- A device binding declares the chunked-append capability only when it grants every primitive a transfer needs; a caller that reads it never reaches a permission denial halfway through a copy or a skill sync (DV-52).

## Glossary

- chunked append: the segmented mode that appends a byte sequence in chunks to a private temporary file on the device and publishes once after checking; follows DV-52
- append id: the handle the device hands back when a chunked append begins, invalid after a device restart; follows DV-52
