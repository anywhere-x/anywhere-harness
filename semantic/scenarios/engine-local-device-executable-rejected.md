---
id: engine-local-device-executable-rejected
title: The engine runs only the device executable the host named, never the one beside itself
proves: [RT-02, RT-03]
edge: [服务接口：宿主给的设备可执行文件缺失、不是绝对路径、不存在、不是普通文件或是符号链接]
---

English | [中文](engine-local-device-executable-rejected.zh.md)

## Given

The engine executable sits in a directory of its own. Beside it, in that same directory, is a regular executable file named `anywhere-device`; nothing in the deployment configuration points at it. The real device executor of this platform is somewhere else, and the host writes its path as `server.local_runtime.device_executable`. `server.local_devices` is `allow`, and the rest of `server.local_runtime` declares a profile directory and a complete scope.

## When

1. Start the engine with `server.local_runtime.device_executable` written as a path relative to the host working directory.
2. Start the engine with the key omitted altogether.
3. Start the engine with the key naming a path that does not exist.
4. Start the engine with the key naming a directory.
5. Start the engine with the key naming a symbolic link to the real device executor.
6. Start the engine with the key naming the real device executable itself, read a file through the local device, and stop the engine.

## Then

- With a relative path and with the key omitted, the engine does not start at all: the configuration is refused as it is loaded, the report names `server.local_runtime.device_executable` and says whether it was missing or not absolute, and no disk was looked at to find out.
- With a path that does not exist, a directory or a symbolic link, the engine starts its local device and that start fails: the engine process exits without printing a ready line, its report names the path it was given and says that it is not a regular file, and no local device process is left behind.
- In none of the five refused starts does the engine become ready, and in none of them is the `anywhere-device` beside the engine executable run: it is neither started nor paired, and the report never presents it as a substitute. The engine went looking nowhere other than the one path the host named.
- With the real device executable, the engine starts it from the path the host named, and the local device is paired because the versions it reports on its Ready frame match the ones the engine is built with. The read succeeds, and the file beside the engine executable took no part in it.
