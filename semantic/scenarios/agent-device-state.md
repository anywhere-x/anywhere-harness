---
id: agent-device-state
title: Each agent keeps its own device state, and switching, follow-up and rewind do not overwrite one another
proves: [DV-08, SA-05]
edge: [执行设备环境：已提交的子代理历史位置与其他代理不同, 执行设备环境：主代理换过位置之后续发一个已有的子代理, 执行设备环境：生效配置从空间 A 选择 B 再选回 A, 执行设备环境：主代理回退到一次切换之前]
---

# Each agent keeps its own device state, and switching, follow-up and rewind do not overwrite one another

English | [中文](agent-device-state.zh.md)

## Given

The session has a main agent. The product declares two devices A and B in the request configuration, declares
workspaces A and B that reference these two devices, and points `workspaces.active` at workspace A — devices come
only from the request configuration, and the deployment configuration has no device list (CF-13, DV-01). The main
agent starts on device A.

## When

1. Replay a subagent's committed history position declaration. The main agent's and the other subagents' next
   calls still go by their own original positions (DV-08).
2. After the product updates the main agent's position, the main agent sends a follow-up to an existing subagent.
   That subagent keeps using its own workspace state, and a newly dispatched subagent inherits the main agent's
   position at this moment (DV-08, SA-05).
3. Workspace A has a committed history directory. The product selects workspace B first, then selects A again. A's
   workspace path and device declaration are unchanged, and the remembered working directory is kept (DV-08).
4. The main agent rewinds to before a switch: the device state is recomputed from the remaining live rows and
   returns to the current device and working directory of that row at the time (DV-08).

## Then

- One agent's switch does not change another agent's current device and working directory (DV-08).
- A follow-up does not copy it; only a new dispatch copies the main agent's device state at this moment (DV-08,
  SA-05).
- When switching back to a workspace, the working directory is the directory this agent last used in that
  workspace (DV-08).
- After the rewind the device state is identical to that row at the time (DV-08).

## Glossary

- **Workspace state**: an agent's currently active workspace and each workspace's working directory; the current
  device is derived from the workspace reference.
- **Follow-up**: the main agent sends another message to a subagent that already exists, creating no new agent.
- **Dispatch**: the main agent creates a new subagent and hands it a task.
