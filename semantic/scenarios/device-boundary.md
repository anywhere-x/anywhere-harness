---
id: device-boundary
title: Access boundaries of the unified device and hidden resources
proves: [DV-02, DV-08, DV-23, DV-24, DV-25, TS-05, TS-06, SK-11, PM-26]
edge: [执行设备环境：技能来源仅在 devices，Skill 引用它, 执行设备环境：当前设备首次准备 STDIO MCP 时无法启动程序, 执行设备环境：上述失败后切换设备或更新整个 MCP 清单, 执行设备环境：A 发现成功，产品配置更新设备或工作目录，尚未调用 MCP, 执行设备环境：切换后首次实际调用，目标设备尚无匹配实例, 执行设备环境：目标实例启动失败或新连接不支持调用, 执行设备环境：显式 cwd 固定，或省略 cwd 后切回原目录, 执行设备环境：同源 env/命令变化、密钥仅重封存、meta 变化, 执行设备环境：多请求同时创建同 Key 或并发调用, 执行设备环境：当前空间/目录缺失、Windows 路径、符号链接、宿主存在同名链接, 执行设备环境：隐藏源、复制、图片、凭据与搜索路径, 执行设备环境：审批挂起后切换目录、停止、失权或重建执行者]
---

English | [中文](device-boundary.zh.md)

## Given

The product declares one shared device as the skill source, as well as several optional workspaces. MCP uses the
same source names, and the device process launch directory differs from the working directory. Switching the
working position is submitted by the product through configuration. The workspace tools here mean the file tools
running in the current workspace.

## When

1. Load the designated skill from the hidden source; try to access the hidden source with the workspace tools.
2. In the current workspace prepare a STDIO program that cannot launch and an independent HTTP MCP, switch to
   another workspace and update the source manifest through the inbox.
3. In another run the manifest is discovered successfully; after switching directory and device, do not call yet,
   then actually call; change the command, environment and meta and switch back to the original directory.
4. Concurrent calls, a simulated instance launch failure, changing position after waiting for approval and then
   resuming, and closing the run ownership.
5. Verify remote images, Windows credentials, symbolic links and same-named host paths, and file publication
   completeness and recovery.

## Then

- The devices all provide file, command and MCP operations; the hidden skill is usable, and the hidden source has
  no entry for direct Agent access.
- A STDIO program's launch failure saves failed; discovery, successful or not, is reused within this run, and HTTP
  is prepared independently.
- Only an actual call obtains an instance by the currently effective directory and launch arguments; a new
  connection's handshake does not re-read the manifest, and concurrent same-Key requests do not launch twice or
  cross responses.
- A failed call keeps its stage and identity, MUST NOT fall back to another device, and MUST NOT be replayed
  automatically within the same call; approval recovery and cleanup do not change other calls' ownership.
- File and path facts come from the actual device, and changing the device process launch directory does not
  change request behaviour; image retries and file publication do not damage historical content.

## Glossary

- Device: the working environment that provides files, process execution and MCP.
