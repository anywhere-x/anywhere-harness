---
id: archive-block-compression
title: Archive blocks are stored compressed, and unarchiving puts them back losslessly
proves: [AR-02, AR-08, AR-14]
edge: [地基：明文 JSON 的存量归档块被取消归档, 地基：压缩或解压中途失败（内容损坏）]
---

# Archive blocks are stored compressed, and unarchiving puts them back losslessly

English | [中文](archive-block-compression.zh.md)

## Given

Session `s-1`: the main agent `m` is idle, and after one normal ending a batch of rows has accumulated in the journal and the inbox (message bodies, tool arguments, path references, all plain-text JSON — images are materialised on the device per SK-11, the journal holds only Attachment path references, no base64).

The same engine database also holds a legacy block archived long ago: plain JSON, no magic header.

## When

1. The product requests archiving `s-1`, using the deployment's 7-day cleanup retention.
2. In the archive transaction the engine serialises the journal and inbox rows into a JSON byte stream, compresses with gzip level 6, prepends the magic header (format identifier + original length) and writes the archive block, deleting the journal, inbox and view rows from the hot tables.
3. The product requests unarchiving: the engine recognises the compression format by the magic header, decompresses back to JSON, puts the rows back into the hot tables as-is (sequence numbers and arrival order unchanged) → appends `session.restored` → recomputes the four views from row 1 → deletes the archive block.
4. Unarchiving is requested for that legacy plain-text block: the read side finds no magic header, reads it back as plain JSON, and likewise puts it back as-is.
5. Another session's archiving throws mid-compression (simulated content corruption): the whole archive transaction rolls back.

## Then

- The new archive block's content starts with the magic header and is not plain JSON; it occupies markedly less than plain packing (about 28% as measured for a text journal) (AR-14).
- After unarchiving, row sequence numbers, arrival order and content match the pre-archive state row by row, the recomputed views match the pre-archive state, and the inbox rows are put back as-is too (AR-08).
- The legacy plain-text block can be unarchived without migration, with the same result as a compressed block (AR-14).
- When compression or decompression fails, the whole transaction rolls back: the hot tables are not emptied and the block is not taken apart, the session keeps its complete pre-/post-archive state, and no half-compressed block is produced (AR-14).
- The behaviour of purge markers (blocks with empty content) is unchanged: emptied when due, and reuse of the session id is rejected (AR-02 and AR-04 are unaffected by compression).
