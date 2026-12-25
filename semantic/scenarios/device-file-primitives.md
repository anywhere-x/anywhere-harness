---
id: device-file-primitives
title: The seven file primitives execute as the device system account
proves: [DV-16]
edge: [执行设备环境：写文件要求仅新建且目标名称已占用, 执行设备环境：符号链接指向数据根外，再经它读写, 执行设备环境：旧协议版本的设备（没有 mkdir / delete / move）]
---

English | [中文](device-file-primitives.zh.md)

## Given

Run the same set of temporary file operations through a real device process's private IPC and through HTTP. The device working directory holds a file `a.txt` (content `v1`), a directory `d/` and a symbolic link `link` pointing at an adjacent directory. The adjacent directory has a file `neighbor.txt`.

## When

1. Overwrite `a.txt` ordinarily with `v2`, then overwrite it again with `v3`. Check the write receipt's `size`, `content_hash` and `modified_at`.
2. Issue two concurrent `create_new: true` writes for an idle name. Issue a write in the same mode for the existing `a.txt`.
3. `stat` an existing file and request the digest; also query a path that does not exist. `list` a directory and an ordinary file. Execute a recursive `mkdir`, an `mkdir` of an existing directory and an `mkdir` treating an ordinary file as a directory.
4. Execute `delete` on an existing directory and on a non-existing path. Execute `move`, covering a missing source, an existing target and an explicitly allowed overwrite.
5. Read and write the adjacent directory through the absolute path, the relative path `../` and `link`. Request create-new for `missing/../new`, and request an ordinary overwrite for a path ending in `/`. Connect a real fixture declaring a protocol version below the minimum.

## Then

- An ordinary write keeps the complete bytes of the last successful publish, and the receipt agrees with the bytes of its own publish. Of concurrent create-news only one side succeeds; an existing target or a lost race returns `FILE_CONFLICT` and keeps the original file.
- Create-new for `missing/../new` returns `PATH_NOT_FOUND`. A write to a path ending in `/` returns `NOT_A_FILE`. Both refusals keep the original directory.
- `stat` hands back the byte size of an existing file and always hands back the real `resolved_path`, with `exists: false` when it does not exist. `list` of an ordinary file returns `NOT_A_DIRECTORY`, and `mkdir` meeting an ordinary file returns `PATH_EXISTS`.
- `delete` hands back `deleted` truthfully; a missing source of `move` returns `PATH_NOT_FOUND`, and an unauthorised overwrite's target conflict returns `PATH_EXISTS`.
- The working directory is used only to interpret relative paths. Whether the adjacent directory is accessible is decided by the device system account's permissions. An old-protocol connection is explicitly refused.
