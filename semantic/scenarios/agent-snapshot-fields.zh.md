---
id: agent-snapshot-fields
title: 代理状态快照给出当前阶段、生效配置、当前设备、上下文占用、调用速度与任务清单
proves: [SV-09, SV-13, V-19]
edge: [服务接口：模型请求失败、退避等待重试, 服务接口：重试时同一步已推过半截逐字输出, 服务接口：停止打断了正在逐字输出的模型, 服务接口：压缩上下文, 服务接口：产品发了一条带新模型、新权限的消息, 服务接口：产品的工作空间配置生效, 服务接口：多个工具并行执行, 服务接口：模型正在逐字输出, 服务接口：模型不流式、一次交回全部内容, 服务接口：退避等待中断线重连]
---

# 代理状态快照给出当前阶段、生效配置、当前设备、上下文占用、调用速度与任务清单

[English](agent-snapshot-fields.md) | 中文

<a id="given"></a>

## 前提

用一个真实引擎进程加脚本化模型服务复现。

会话 `s-as` 的主代理 `m` 空闲，请求配置里声明两台设备 `d1`、`d2`，并把
`workspaces.active` 指向引用 `d1` 的 `ws-1`——设备只来自请求配置，部署配置里没有设备清单
（CF-13、DV-01）。产品的对话界面打开事件流 `POST /sessions/updates/subscribe`（body 带
`session_id`、`agent_id`）；界面上的“正在重试”
“正在整理上下文”、当前模型与权限、当前设备、上下文占用、调用速度与任务清单都只取 `agent` 快照，不从时间线
工具卡、自己发过的请求或别的字段推算。

<a id="when"></a>

## 经过

1. 连接开头的 `agent` 快照：`step: 0`、`stage: null`、`config_request_id: null`、
   `model: null`、`permission: null`、`context_usage: null`、`last_call: null`。
2. 产品带请求编号 `r-1` 发消息，配置里 `context` 段 `window: 10000`、
   `trigger_ratio: 0.5`。读入后的 `agent` 快照 `config_request_id: r-1`，`model` 为这份配置的
   `{id, name, provider}（id原样保留产品模型身份，未声明为null）`，`permission` 为权限摘要 `{preset, name, presence, attitude}`；声明的权限预设引用和权限显示名保留，显示名不参与权限计算；请求模型时 `stage`
   为 `null`，`step` 与这一步的 `live` 片段、时间线条目的 `step` 相同。
3. 第一次模型请求以可重试错误失败，适配器建议等 3 秒：流水不写行，事件流收到 `live`
   （`kind: model_retry_wait`、`key: "1"`）的 `started`，之后每秒一条 `update`，
   `remaining_s` 递减、`label` 跟着变，第二次尝试开始前收到 `ended`；`stage` 一直是
   `null`。等待期间断线重连：下一秒的 `update` 到达后倒计时接着显示。第一次尝试已推过
   的半截 `text` 片段带 `attempt: 1`；第二次尝试的片段带 `attempt: 2`，产品丢掉
   旧组。每个片段都带 `stats`（`estimated: true`，从第一个片段起，速度就包含请求发出后的初始等待时间），
   不另发事件。成功后流水只有一行 `model.call`：`outcome: completed`、`attempts: 2`，
   `retries` 一项带原因码与 `retry_after_ms: 3000`；时间线只有第二次尝试的正文卡，`last_call` 带 `first_token_ms`、
   `duration_ms`、准确的 `completion_tokens` 与 `tokens_per_s`；`context_usage` 为
   `{used: prompt_tokens + completion_tokens, window: 10000, compact_at: 5000}`。
4. 模型一次交出 `Write` 与 `Read`：按 K-15，副作用调用先结束，再执行后面的只读调用。在任一工具仍在执行时读取状态与事件流，`stage` 应为 `{kind: tool, call_ids: [该调用编号]}`；全部结束后为 `null`。另外暂缓观察发布，让派发与结束先完成，再恢复发布，验证当前快照为已结束状态，而时间线仍保留该调用的完整事实。
5. 产品在模型请求期间提交配置，选择 `ws-2`。读入前 `agent` 快照仍显示 `ws-1`。下一步读入配置后，`workspace` 给出 `ws-2` 和它的当前工作目录，`config_request_id` 指向这次产品请求。
6. 产品带 `r-2` 发一条换了模型并重新声明 `ws-1` 的消息：读入之前 `config_request_id` 仍是 `r-1`；
   读入那一步起变为 `r-2`，`model` 换成新模型，`workspace` 切回 `ws-1`，`context_usage` 的窗口与阈值按新配置算。
   mock 模型一次交回全部内容、不流式，`last_call.first_token_ms` 为 `null`。5 秒交回 100 个输出 token 时，
   `tokens_per_s` 为 20，与等待 4.9 秒才收到首片段、总耗时同为 5 秒的流式调用一致。
7. 产品在代理空闲时发一条带压缩意图的消息（主动压缩，CP-10）。压缩进行中 `stage` 为 `null`。
   这次执行以 `compaction_done` 结束，无普通模型调用。成功压缩后的首个 `docs.agent` 快照与重开读取
   均给出 `basis: estimate` 的 `context_usage.used`，取当前请求里的系统前缀、工具定义、摘要、保留原文和压缩点提醒。
   `last_call` 不变。下一次带完整 usage 的成功模型调用将用量重新校准为 `basis: usage`。
   压缩失败或被停止时，压缩结局不会使原有实测基线失效。
8. 产品在模型逐字输出时停止执行：停止收尾把当前步的半截输出从 live 文档收拢成一行
   `model.call(interrupted)`，与本步的开始、结束及执行结束行一起提交。时间线保留模型原话，
   模型上下文在同一条回答后加 `model_interrupted` 提醒。若采集的是第二次尝试的片段，
   `attempts` 为 2，live 未提供真实失败明细时 `retries` 为空。`agent` 快照变为空闲、
   `stage: null`，产品丢掉这一组片段。
9. 再发一条消息，模型这次一个字都没发出来就被停止：流水里没有这次的 `model.call`
   （等于没问出去），时间线没有它的正文卡，模型上下文里也不多出一条 `assistant`
   消息；这次执行照常以 `run.ended(interrupted)` 收尾，`agent` 快照回到空闲。

<a id="then"></a>

## 应该看到

- `agent` 快照带 `step`、`stage`、`config_request_id`、`device`、`context_usage`、
  `model`、`permission`、`last_call`，取值都由引擎从流水折叠或按生效配置算出
  （SV-09、V-19）。
- `stage` 只在执行工具时非空；重试倒计时经 `live` 的 `model_retry_wait`
  每秒推一次，`remaining_s` 由引擎算出；`live` 的 `text` / `thinking` /
  `tool_call` 片段带这次尝试的 `attempt` 与估算的 `stats`（SV-13）。
- 任一字段变化的提交产生观察提示；快照来自发布或连接补齐时的只读状态，不保证回放每一个短暂中间阶段。正在执行时能观察到准确调用编号；延迟发布时快照收敛到最新状态，时间线事实仍完整保留。字段都没变的提交不推（SV-09、SV-03）。
- 上下文总量保留供应商给出的完整输入与输出用量，包括实际送入的系统提示词、工具定义和图片；缓存命中量不从输入量扣除。成功调用之后新增的用户输入、工具结果、提醒和停止产生的半截输出按消息估算累加，成功回答本身与步结束不重复累计；缺失 usage 不补零，真实零仍是实测值。成功压缩、替换渲染输入的配置或改变工具定义时，旧基线失效。缺少有效基线时用当前请求投影估算，同一版本的通知和重开读取返回同一估算。投影不可用时 `used: null`、`basis: estimate`、`complete: false`。新的完整 usage 重新校准。
- 从流水重算代理状态视图，`stage`、`last_call`、`context_used` 与增量折叠结果一致（V-19）。

- 完成有用量的调用后重开，最近一次调用及两级累计与记录一致。纯压缩执行保留会话累计，本次无模型用量。升级或恢复旧记录时，为每个有计量的已结束执行补齐用量，原始记录不变。

<a id="glossary"></a>

## 术语表

- **当前阶段**：`agent` 快照的 `stage`，主循环此刻是否在执行工具、在执行哪几个调用；
  由派发行与结束行配对得出（SV-09）。
- **生效配置**：从读入那一步起生效的那份请求配置；`config_request_id` 指出它随哪条
  产品请求送来（SV-09、CF-03）。
- **上下文占用**：`agent` 快照的 `context_usage`，完整 usage 基线加后续新增消息估算、窗口
  大小与预判压缩阈值（SV-09）。
- **调用速度**：首 token 延迟、耗时、输出量与每秒输出量；生成中由片段的 `stats` 给
  估算值，结束后由 `agent` 快照的 `last_call` 给准确值（SV-13、SV-09）。
