---
id: device-entry-files
title: The file entries of the device operation entry
proves: [DO-06, DO-07, DO-08]
edge: [服务接口：`files/stat` 一批里有一项不存在, 服务接口：读一个 100 MiB 的文件不给 `length`, 服务接口：普通保存与仅新建遇到已有文件, 服务接口：删除数据根]
---

English | [中文](device-entry-files.zh.md)

## Given

The caller holds the product key of a real engine test instance and uses a configuration pointing at a temporary device directory containing `big.bin` (100 MiB), `note.txt` and `d/`.

## When

1. A batch `files/stat` queries `note.txt`, a non-existent file and an adjacent directory path.
2. `files/read` reads `big.bin`, omitting `length`. Separately `files/read` reads the directory `d/`.
3. Another caller first writes `note.txt`. Then submit an ordinary save, then submit an explicit create-new for the same name.
4. Through multipart `files/write`, submit `meta` and the raw bytes `content`, writing into a parent directory that does not yet exist.
5. Execute `files/mkdir`, `files/delete` and `files/move`, using three kinds of path: already existing, originally non-existent, and the data root kept by the entry.

## Then

- The batch `stat` returns item by item in input order, a missing item having an independent `exists: false` and the real resolved path (DO-06).
- With the length omitted the first 16 MiB are returned, `X-File-Size` is still 100 MiB, and reading a directory returns `NOT_A_FILE` (DO-06).
- An ordinary save publishes the complete bytes, and an explicit create-new conflicts and keeps the original file. The new parent directory is created by the device. `size`, `content_hash` and `modified_at` come from the successful write receipt (DO-07, DV-16).
- Directory operations accurately report already existing or missing. The product entry handles a request to delete the data root per DO-08.
