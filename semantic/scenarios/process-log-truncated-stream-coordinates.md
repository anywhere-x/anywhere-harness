---
id: process-log-truncated-stream-coordinates
title: After the process log reaches the per-file cap, reading still goes by the original output byte positions
proves: [BP-12]
edge: [执行设备环境：进程日志达到单文件上限]
---

English | [中文](process-log-truncated-stream-coordinates.zh.md)

## Given

A local Rust device starts a background process. The beginning, middle and end of the output are byte-by-byte distinguishable, and the process outputs in segments, waiting between segments.

## When

1. Let the process output until 1 byte short of 2 MiB; read the on-disk file, the process status, and request a small segment of the process log from original output position 0.
2. Let the process output 1 more byte, and repeat the three reads while the process is still running.
3. Let the process append another segment of output so that the on-disk file reaches 2 MiB a second time. Read the file after the second rewrite and the process status.
4. Let the process append an ending and exit. View the file and the process status, and read the ending from near the end of the original output. After the process retires, re-read with the same cursor and read the whole kept head. Then request a segment of log crossing the head's boundary, continue reading segment by segment from the returned cursor up to the end of the original output, and read once more at the end.

## Then

- Before first reaching the cap, the file keeps all the bytes output so far as they are, and the device declares `log_complete=true`. At exactly 2 MiB, the file contains only the 256 KiB beginning as it was, one line stating that 786432 bytes were discarded this time, and the last 1 MiB as it was at the cap. When the cap is reached the second time, the file keeps the same beginning, the current last 1 MiB and a note stating the newly discarded amount this time of 786400 bytes. The ending of the continued output is appended after them. The file read at each point in time does not exceed 2 MiB.
- Before and after truncation, the active process can be read from the most recent 1 MiB memory window. When position 0 is requested, `base_offset` jumps to that window's start, returning the bytes matching that original output position. After truncation, both the process status and the process-log read declare `log_complete=false` before and after retirement.
- The process status's `next_offset` is the original output's cumulative length before and after retirement, and the same non-zero cursor returns the same ending and byte position. A read crossing the end of the 256 KiB head hands back the head's remaining bytes first, and the next read continuing from the head's end uses a larger `base_offset` to jump to the start of the kept tail on disk. The head and tail read segment by segment are bytes of the original output, and the note appears only in the file. Reading once more at the end of the original output returns an empty body, `base_offset` and `next_offset` both equal to the original output's cumulative length, and declares `exited=true`.

## Glossary

- **Memory window**: the most recent segment of the original output the device provides before the process retires.
- **Original output byte position**: the byte position cumulative from the process's start. `base_offset` is the start of this returned fragment, and `next_offset` is the position to continue reading from that fragment. The process status's `next_offset` indicates the current end of the original output.
- **Retire**: the device releases the process's memory window, and the same Runtime can read the kept on-disk intervals by the original process id.
