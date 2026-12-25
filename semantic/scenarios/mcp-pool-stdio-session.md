---
id: mcp-pool-stdio-session
title: STDIO shares instances by session and real device binding
proves: [TL-23, TL-24]
edge: [工具与权限：主子代理跨 run 共用 STDIO 与更换设备 binding]
---

English | [中文](mcp-pool-stdio-session.zh.md)

## Given

Two sessions use a running device, and the first session has a main agent and subagents. The STDIO service can report the current physical instance identity and the calls it receives.

## When

1. The main agent, subagents and later runs of the first session call with the same source name, effective command, env and real cwd.
2. The second session calls with the same declaration, then the first session uses a device with the same display id but a different real binding.
3. In the first session only modify meta, adjust the env object key order or re-seal the same key, then call.
4. Change the real env, the command argument order and the real cwd respectively, then call; also express the same real cwd with a different path.

## Then

- The main agent and subagents of the first session share one live process and protocol connection across runs, and each one's request results are correctly paired.
- The second session and the device with a different real binding each obtain an isolated instance; the same display id does not reuse the old connection.
- meta, the env object order and re-sealing the same key do not rebuild; a change of real env, command argument order or real cwd separates instances, and an equivalent path of the same real cwd reuses.
- One agent or run ending does not close the instance other users share.
