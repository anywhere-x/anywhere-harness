---
id: process-callback-loss
title: 临时断线保留登记，执行环境结束只投递一次安静通知
proves: [BP-03, BP-05, BP-07]
edge: [执行设备环境：设备重启后进程不见了]
---

# 临时断线保留登记，执行环境结束只投递一次安静通知

[English](process-callback-loss.md) | 中文

<a id="given"></a>

## 前提

工具因前台预算到期或收件箱让位，明确把同一个命令转到后台。登记保留启动响应声明的稳定设备身份、原 Runtime 身份、进程编号与调用编号。设备只回答请求，不主动调用引擎。

<a id="when"></a>

## 经过

1. 网络暂时断开、当前鉴权被拒或设备清单暂时没有可用连接，等待者退避并保留登记，不猜成 lost。
2. 引擎重启，远端设备的 Runtime 没变：按原登记重建等待者，原命令继续运行，不重执行、不接管另一个 Runtime。
3. 原 Runtime 正常关闭或其私有 worker 收到宿主管道 EOF：经同一个关闭入口，停止本轮工具明确纳管的后台进程组及其普通子孙。
4. 新 Runtime 对原登记的稳定设备/Runtime 身份，在当前授权通过后明确返回 `runtime_ended` 和 `wake=false`。执行环境已结束并不宣称所有物理进程已清理成功。
5. 重复等待、并发结算或用户放弃与结算相遇：沿原同事务结算入口，只在原调用身份仍匹配时写一份通知并删除登记。
6. 旧登记没有完整 Runtime 身份证据：不补当前 Runtime、不生成 runtime_ended；继续原查询，正常完成或明确不存在仍可收口，无法确认归属则保留 unresolved，交离线处置或用户明确放弃。

<a id="then"></a>

## 应该看到

- 网络、任意 `PERMISSION_DENIED`、`RUNTIME_INSTANCE_MISMATCH` 都不会被猜成 Runtime 已结束；当前同稳定设备认证后的结构事实才可收口。
- `runtime_ended` 通知是 lost，原因为“执行环境结束”；只写一次、登记删除，不产生新 `run.started`，不主动 wake，不解除已有 run 的收件箱等待。正常步边界仍可读入真实通知，普通 silent progress 与正常命令结局保持原唤醒规则。
- 关闭软件只关闭它拥有的 Local Runtime/内嵌引擎，独立远端 Device 继续运行。普通前台成功后自行 `&`/`nohup` 服务不因有子孙而纳管。非纳管没有主动清理信号，输出观察 FD 仍随宿主关闭，writer 可按普通 PIPE 语义遇到 EPIPE/SIGPIPE；不承诺保活、不代管输出、不新增 spool，独立服务自行重定向或交服务管理器。cleanup complete 仅描述纳管清理范围。
- 纳管依据只有工具前台转后台的明确分支；关闭与注册并发不会留下已经纳管却未清理的进程。
- POSIX 对未 reap 的原纳管 child，在同一 owner 锁内核对并终止原组；宿主不得另行 waitpid(-1)/自动回收。leader 已 reap 的历史 PGID 不再被追杀，无法确认的后代给出固定非秘密 cleanup_unverified 诊断。主动另建会话/脱组、底层 Python worker 或内嵌 Engine 遭 SIGKILL 的清理保障仍受平台限制，不以 exit 回调冒充强杀保障；Windows 整树清理未实施或验收。

<a id="glossary"></a>

## 术语表

- **纳管后台进程**：工具预算到期或收件箱让位后，由设备明确声明 `backgrounded=true` 的同一个进程。
- **Runtime 结束**：原执行环境不再拥有执行权；与临时断线、物理进程已清理成功是不同事实。
- **unresolved**：原执行环境归属证据不足，不能自动判定结局。
