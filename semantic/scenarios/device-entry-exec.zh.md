---
id: device-entry-exec
title: 产品命令：超时与截短如实、缺能力不发请求、沙箱由产品显式决定
proves: [DO-09, DO-10, DO-11]
edge: [服务接口：调用方再次明确发送相同编号的 `exec`, 服务接口：命令跑过 `timeout_ms`, 服务接口：命令输出 5 MiB, 服务接口：产品用 `exec` 写数据根外的文件、读 `~/.ssh`, 服务接口：设备没有 shell 能力]
---

# 产品命令：超时与截短如实、缺能力不发请求、沙箱由产品显式决定

[English](device-entry-exec.md) | 中文

<a id="given"></a>

## 前提

用一个真实引擎进程加脚本化模型服务复现。产品密钥认定调用方 `admin`。设备 HTTP 传输不参与这些命令语义测试。

<a id="when"></a>

## 经过

1. `exec`（`echo hi`）：交回 `exit_code: 0`、`output: "hi\n"`、
   `truncated: false`、`timed_out: false`。
2. `exec`（`sleep 10`，`timeout_ms: 500`）：设备结束命令，交回
   `timed_out: true`——HTTP 200，如实的结果，不是拒绝。
3. `exec`（输出 5 MiB 的命令）：交回开头 1 MiB 与 `truncated: true`。
4. `exec`（`timeout_ms: 700000`）：超过上限 600000，拒绝
   `INVALID_ARGUMENT`；缺 `request_id` 或 `command` 同样拒绝。
5. `exec` 对 `no-shell` 设备：拒绝 `DEVICE_UNSUPPORTED`，请求没有发出去
   ——错误码说明的是"设备没这能力"，不是设备上的报错。
6. `exec "echo x > /outside.txt"`（设备根外）与 `exec "cat ~/.ssh/id_ed25519"`：
   两条都照常跑——产品替人在自己的机器上执行命令，本次请求没有下发沙箱
   策略，不套沙箱就是产品的显式选择（DO-10）。能不能写、能不能读由操作
   系统自己的文件权限回答。
7. `exec "pwd"` 带 `cwd`：命令在那个目录里跑，目录在设备根外也一样——路径只
   解析、不判边界；目录不存在时命令不执行，失败来自起进程这一步。
8. 同一 `exec` 显式再次送达（同 `request_id`）：调用编号由调用方与 `request_id` 确定性推出，设备仍可能再次执行。入口不保存请求结果，也不自动重试结果不明的副作用。
9. 请求显式带 `apply_sandbox: true` 与 `sandbox_paths`：命令在声明的沙箱里
   执行，越界写被沙箱拒绝；请求了设备能力报告不支持的沙箱机制时明确失败，
   不假装已隔离执行（DO-10）。不带 `apply_sandbox` 的请求按第 6 步裸跑。

<a id="then"></a>

## 应该看到

- 超时与截短是结果的一部分：产品看到 `timed_out` / `truncated` 就知道
  发生了什么，不需要从错误码里猜（DO-09）。
- 能力门在请求之前：没报告 shell 就不发请求（DO-09、DV-02）。
- 产品的命令不带代理权限；要不要沙箱是产品逐条请求显式下发的策略结果，
   不带就按人在终端里的原生权限执行（DO-10）。
- 调用编号确定性推出只用于本次请求与响应配对；调用方再次明确发送同一 `request_id` 仍是全新操作，重新取设备样本并准备新票与新期限，不做执行去重或跨请求内容冲突判断（DO-11、EX-02）。
