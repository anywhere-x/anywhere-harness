---
id: device-exec-cwd-and-limits
title: exec_shell 的工作目录与输出上限：不判边界、截短如实
proves: [DV-17]
edge: [执行设备环境：`exec_shell` 的 `cwd` 是一个不存在的目录]
---

# exec_shell 的工作目录与输出上限：不判边界、截短如实

[English](device-exec-cwd-and-limits.md) | 中文

<a id="given"></a>

## 前提

用一个真实引擎进程加脚本化模型服务复现。
设备根为临时目录；根内已有子目录 `sub/`。

<a id="when"></a>

## 经过

1. `exec_shell("pwd", cwd="sub")`：命令在 `sub` 里跑，输出是它的绝对路径。
2. `exec_shell("pwd")` 不给 `cwd`：缺省设备根，输出就是设备根。
3. `exec_shell("pwd", cwd="../elsewhere")`：`cwd` 照常解析成那个绝对路径，
   命令在那里跑——路径只解析、不判边界。目录不存在时命令不执行，失败来自
   起进程这一步。
4. `exec_shell("head -c 5242880 /dev/zero | tr '\\0' 'x'")`：输出 5 MiB，
   调用方传 `max_output_bytes` 为 1 MiB 时，交回开头 1 MiB 与
   `truncated: true`——上限由调用方传入，超出保留开头。
5. `read_process_log(process_id, offset, max_bytes)`：交回 `data`、
   `next_offset`（字节位置）与 `exited`（进程已退出且输出已读到末尾）；
   带 `next_offset` 续读拿到的是后续内容，不重不漏。

<a id="then"></a>

## 应该看到

- `cwd` 与文件原语走同一条路径解析（DV-17、DV-16）：只算落点，不判边界。
- 输出上限截短是如实的结果：`truncated: true` 告诉调用方还有更多，
  不是错误（DV-17）。
- `read_process_log` 的返回形状带字节位置：续读靠 `next_offset`，
  不靠调用方自己数（DV-17）。
