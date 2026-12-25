---
id: read-page-unicode-continuation
title: Read pages the original file when the length is omitted or oversized, and hands back an accurate continuation position
proves: [TL-19, DV-16]
edge: [工具与权限：Read 省略长度或给超大长度并逐页读取 Unicode 原文件]
---

English | [中文](read-page-unicode-continuation.zh.md)

## Given

On the current device there is a UTF-8 original file containing Chinese characters, emoji and Latin characters;
in some cases the device is a remote HTTP device, and in others the device is the local one.
The model can omit the read length, or give a length far exceeding the file size.

## When

1. Read the original file with the read length omitted; then read the same file with a length far exceeding the
   file size. Both calls page through by the next byte position handed back, until a declaration says the end of
   the file is reached.
2. Set the read length to 1 byte, and page through the same file to the end of the file.
3. Repeat step 1 with another original file larger than one page, recording the read length requested from the
   device each time.
4. Let the start, the end or both fall in the middle of a multi-byte character, then continue reading by the next
   byte position actually handed back. Also read a segment containing invalid UTF-8.
5. Repeat the paged reads and the two-end completion on the local device.
6. By device file locator and by ordinary path, compare `100-175` and `100,175`, read `2,3`, `2,$`, `-2` and
   `bytes=2-4` respectively, then pass in a wrong format and a directory.

## Then

- Each page hands back only complete UTF-8 characters, with no split character; the paged bodies concatenated in
  order are byte-for-byte identical to the original file, with nothing missing and nothing repeated.
- Each page declares this page's starting byte position, this page's actual byte count, the next byte position
  and whether the end of the file is reached; the next byte position equals the starting position plus this
  page's actual byte count, and continuing from it skips no byte and repeats none.
- An omitted length and an oversized length give the same pages: the number of characters a single page hands back
  is no more than the total number of characters handed back by the paged reads with a length of 1 byte; every
  read length requested from the device has an upper bound, no more than the page's target byte count plus 6,
  taking at most 3 extra bytes at each end.
- The start is completed backwards and the end forwards to the split character, and the body keeps complete
  characters. The range notice states the positions before and after the adjustment, and reading continues from
  the actual end. An encoding error is reported only for genuinely invalid UTF-8.
- All of the above give the same result on the local device and the remote device, and no tool-result offload
  notice is produced in the process.
- When a hyphen and a comma specify the same line range, the body and the continuation position are the same.
  Line numbers start from 1, the first and last lines are both included, and a trailing newline does not count as
  an extra line. The body keeps line breaks. The notice gives the total size, the modification time, the actual
  range and continuation arguments that can be copied directly. A wrong syntax and a non-file target both return
  no body. A range format error gives only a result saying the file was not read and guidance for correcting the
  arguments.

## Glossary

- **Next byte position**: the position after the body actually handed back in the original file, corresponding to
  the `next_offset` declared in the result.
- **Offload notice**: the notice the engine appends when it saves a full copy of the tool result elsewhere; it
  should not appear when reading the original file by pages.
