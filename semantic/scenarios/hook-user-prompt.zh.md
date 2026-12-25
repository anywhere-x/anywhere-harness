---
id: hook-user-prompt
title: 步边界钩子认出用户消息：只能往后追加，不能改写或作废
proves: [HK-02, HK-10]
edge: [工具与权限：执行开始那次 `step_boundary`, 工具与权限：钩子往返期间新到一条用户消息, 工具与权限：`step_boundary` 想改写或作废待读消息, 工具与权限：同步处理者没写 `on_failure`]
---

# 步边界钩子认出用户消息：只能往后追加，不能改写或作废

[English](hook-user-prompt.md) | 中文

<a id="given"></a>

## 前提

会话 `s-72`，主代理 `m`。配置的 `hooks` 数组有一个同步的 `step_boundary` 处理者 `context`
（`on_failure: pass`）：请求的待读消息清单里有 `kind: message` 时回 `inject`
（标题"项目状态"、正文一段环境说明），否则回 `pass`。产品通过 `/sessions/inputs/submit` 发来
一条用户消息"把这个接口改成流式"，产品请求编号是 `req-7`。模型按脚本推进。

<a id="when"></a>

## 经过

1. 消息先进收件箱（IB-01），此时流水里还没有它的任何行。
2. 执行开始这次读入之前，引擎调 `step_boundary`：载荷的 `phase` 为 `initial`，
   `pending_inputs` 含 `kind: message`、`request_id: req-7`、标题与正文，
   `context_compacted` 为 `false`。
   这次调用锚定唤起这次执行的那条消息：用的配置就是本次读入将生效的那份（CF-03 的例外），
   执行编号在调用前先生成，与随后 `run.started` 用同一个。
3. `context` 从清单认出这是用户消息，回 `inject`（标题"项目状态"、正文那段说明）：
   注入行**不单独提交**，并入 `run.started` 与读入的同一事务；来源键
   `hook:context:{执行编号}:exec_start`。
4. 同一事务里的读入一次取走两行（先用户消息、后注入行，按到达顺序），同样在这个事务里
   写成两行 `input.received`；于是问模型时，上下文里先有用户那句话，紧跟那条环境说明。

<a id="then"></a>

## 应该看到

- 用户消息原样读入：正文、来源键、配置、压缩意图、是否进模型输入都没被钩子改动
  （D-03、CF-02、CP-11）；注入行排在它后面（到达顺序）。
- 注入行是 `input.received`（`source=inbox`、`kind=system_notice`、`wake=false`），
  来源键 `hook:context:{执行编号}:exec_start`，不出时间线卡片；写入不做唤醒判断（W-02）——
  它发生在已持有执行权的推进路径上。
- 崩在这次事务之前：什么都没发生；崩在之后：执行已存在，接手按来源键查一次就跳过，
  不重复调用、不重复注入。
- 下一个读入点（第一个步边界，`phase` 为 `before_step`）的待读清单为空：`context` 回 `pass`，
  不注入。两个读入点各有自己的事件编号和注入来源键。
- 钩子往返期间新到一条用户消息：它不在本次清单里，本次也不读它，留给下一个读入点的
  清单带出。
- 处理者想改写或作废待读消息：做不到，只能追加系统通知，待读消息原样读入（D-03）。
- 处理者想回 `deny` 之类的取值：响应非法按失败处理，按 `on_failure: pass` 放过——
  用户消息照常读入，只是没有注入；诊断里留一笔（HK-06）。
- 处理者声明缺少 `on_failure` 时，配置校验拒绝（HK-01）。
